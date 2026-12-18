use crate::{GifEncoderWrapper, GifEncodingError, GifQuality};
use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::mpsc::{SyncSender, sync_channel},
    thread::{self, JoinHandle},
};

pub const DEFAULT_CHUNK_FRAMES: usize = 16;
const MIN_DELAY_CS: u64 = 2;
const MAX_DELAY_CS: u64 = u16::MAX as u64;

struct Chunk {
    frames_tx: Option<SyncSender<(Vec<u8>, usize)>>,
    worker: JoinHandle<Result<(), GifEncodingError>>,
    path: PathBuf,
    first_frame: u64,
    frames: u64,
}

/// Encodes a GIF by cutting the frame stream into contiguous chunks, encoding up to
/// `workers` chunks with independent gifski pipelines and joining the results in order.
/// Each chunk starts with a full frame, so output differs from a single pipeline only at
/// the chunk seams.
pub struct ParallelGifEncoder {
    output: Option<BufWriter<File>>,
    temp_prefix: PathBuf,
    width: u32,
    height: u32,
    fps: u32,
    quality: GifQuality,
    workers: usize,
    chunk_frames: usize,
    pending: VecDeque<Chunk>,
    next_chunk_index: usize,
    frame_index: u64,
    wrote_header: bool,
    finished: bool,
}

impl ParallelGifEncoder {
    pub fn new<P: AsRef<Path>>(
        path: P,
        width: u32,
        height: u32,
        fps: u32,
        quality: GifQuality,
        workers: usize,
        chunk_frames: usize,
    ) -> Result<Self, GifEncodingError> {
        if fps == 0 || width == 0 || height == 0 || chunk_frames == 0 {
            return Err(GifEncodingError::InvalidFrameData);
        }
        let path = path.as_ref();
        let output = BufWriter::new(File::create(path)?);
        let mut temp_prefix = path.as_os_str().to_owned();
        temp_prefix.push(".chunk");
        Ok(Self {
            output: Some(output),
            temp_prefix: PathBuf::from(temp_prefix),
            width,
            height,
            fps,
            quality,
            workers: workers.max(1),
            chunk_frames,
            pending: VecDeque::new(),
            next_chunk_index: 0,
            frame_index: 0,
            wrote_header: false,
            finished: false,
        })
    }

    pub fn add_frame(
        &mut self,
        frame_data: &[u8],
        bytes_per_row: usize,
    ) -> Result<(), GifEncodingError> {
        self.submit(frame_data.to_vec(), bytes_per_row)
    }

    pub fn add_frame_owned(
        &mut self,
        frame_data: Vec<u8>,
        bytes_per_row: usize,
    ) -> Result<(), GifEncodingError> {
        self.submit(frame_data, bytes_per_row)
    }

    pub fn frame_count(&self) -> u32 {
        self.frame_index as u32
    }

    fn submit(&mut self, frame: Vec<u8>, bytes_per_row: usize) -> Result<(), GifEncodingError> {
        if self.finished {
            return Err(GifEncodingError::EncoderFinished);
        }
        let needs_chunk = self
            .pending
            .back()
            .is_none_or(|chunk| chunk.frames as usize >= self.chunk_frames);
        if needs_chunk {
            self.close_last_chunk();
            while self.pending.len() >= self.workers {
                self.flush_oldest()?;
            }
            self.start_chunk()?;
        }
        let chunk = self.pending.back_mut().expect("chunk was just started");
        let sent = chunk
            .frames_tx
            .as_ref()
            .is_some_and(|tx| tx.send((frame, bytes_per_row)).is_ok());
        if !sent {
            return Err(self.worker_failure());
        }
        chunk.frames += 1;
        self.frame_index += 1;
        Ok(())
    }

    fn start_chunk(&mut self) -> Result<(), GifEncodingError> {
        let mut path = self.temp_prefix.as_os_str().to_owned();
        path.push(format!("{}", self.next_chunk_index));
        let path = PathBuf::from(path);
        self.next_chunk_index += 1;
        let mut encoder = GifEncoderWrapper::new_with_quality(
            &path,
            self.width,
            self.height,
            self.fps,
            self.quality.clone(),
        )?;
        let (tx, rx) = sync_channel::<(Vec<u8>, usize)>(self.chunk_frames);
        let worker = thread::spawn(move || {
            while let Ok((frame, bytes_per_row)) = rx.recv() {
                encoder.add_frame_owned(frame, bytes_per_row)?;
            }
            encoder.finish()
        });
        self.pending.push_back(Chunk {
            frames_tx: Some(tx),
            worker,
            path,
            first_frame: self.frame_index,
            frames: 0,
        });
        Ok(())
    }

    fn close_last_chunk(&mut self) {
        if let Some(chunk) = self.pending.back_mut() {
            chunk.frames_tx = None;
        }
    }

    fn worker_failure(&mut self) -> GifEncodingError {
        for chunk in self.pending.iter_mut() {
            chunk.frames_tx = None;
        }
        while let Some(chunk) = self.pending.pop_front() {
            let result = chunk.worker.join();
            let _ = fs::remove_file(&chunk.path);
            match result {
                Ok(Err(error)) => return error,
                Err(_) => return GifEncodingError::Gifski("GIF chunk worker panicked".into()),
                Ok(Ok(())) => {}
            }
        }
        GifEncodingError::EncoderFinished
    }

    fn flush_oldest(&mut self) -> Result<(), GifEncodingError> {
        let Some(mut chunk) = self.pending.pop_front() else {
            return Ok(());
        };
        chunk.frames_tx = None;
        let joined = chunk.worker.join();
        let result = match joined {
            Ok(Ok(())) => self.append_chunk(&chunk.path, chunk.first_frame, chunk.frames),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(GifEncodingError::Gifski("GIF chunk worker panicked".into())),
        };
        let _ = fs::remove_file(&chunk.path);
        result
    }

    fn append_chunk(
        &mut self,
        path: &Path,
        first_frame: u64,
        frames: u64,
    ) -> Result<(), GifEncodingError> {
        let mut data = fs::read(path)?;
        let target = delay_centiseconds(first_frame + frames, self.fps)
            - delay_centiseconds(first_frame, self.fps);
        let layout = GifLayout::parse(&data)?;
        layout.retime_last_frame(&mut data, target)?;
        let output = self
            .output
            .as_mut()
            .ok_or(GifEncodingError::EncoderFinished)?;
        let start = if self.wrote_header {
            layout.frames_start
        } else {
            0
        };
        output.write_all(&data[start..layout.trailer])?;
        self.wrote_header = true;
        Ok(())
    }

    pub fn finish(mut self) -> Result<(), GifEncodingError> {
        self.finish_inner()
    }

    fn finish_inner(&mut self) -> Result<(), GifEncodingError> {
        if self.finished {
            return Ok(());
        }
        self.finished = true;
        self.close_last_chunk();
        while !self.pending.is_empty() {
            self.flush_oldest()?;
        }
        let mut output = self
            .output
            .take()
            .ok_or(GifEncodingError::EncoderFinished)?;
        if !self.wrote_header {
            return Err(GifEncodingError::InvalidFrameData);
        }
        output.write_all(&[0x3b])?;
        output.flush()?;
        Ok(())
    }
}

impl Drop for ParallelGifEncoder {
    fn drop(&mut self) {
        for chunk in self.pending.iter_mut() {
            chunk.frames_tx = None;
        }
        while let Some(chunk) = self.pending.pop_front() {
            let _ = chunk.worker.join();
            let _ = fs::remove_file(&chunk.path);
        }
    }
}

fn delay_centiseconds(frame: u64, fps: u32) -> u64 {
    (frame * 100 * 2 + fps as u64) / (fps as u64 * 2)
}

struct GifLayout {
    frames_start: usize,
    trailer: usize,
    last_delay_offset: usize,
    delays: Vec<usize>,
}

fn invalid() -> GifEncodingError {
    GifEncodingError::Gifski("Unsupported GIF chunk layout".into())
}

impl GifLayout {
    fn parse(data: &[u8]) -> Result<Self, GifEncodingError> {
        if data.len() < 13 || !data.starts_with(b"GIF89a") {
            return Err(invalid());
        }
        let mut pos = 13;
        if data[10] & 0x80 != 0 {
            pos += 3 << ((data[10] & 7) + 1);
        }
        let mut frames_start = None;
        let mut delays = Vec::new();
        loop {
            match *data.get(pos).ok_or_else(invalid)? {
                0x3b => break,
                0x21 => {
                    let label = *data.get(pos + 1).ok_or_else(invalid)?;
                    if label == 0xf9 {
                        frames_start.get_or_insert(pos);
                        if data.get(pos + 2) != Some(&4) {
                            return Err(invalid());
                        }
                        delays.push(pos + 4);
                    }
                    pos = skip_sub_blocks(data, pos + 2)?;
                }
                0x2c => {
                    frames_start.get_or_insert(pos);
                    let packed = *data.get(pos + 9).ok_or_else(invalid)?;
                    pos += 10;
                    if packed & 0x80 != 0 {
                        pos += 3 << ((packed & 7) + 1);
                    }
                    pos = skip_sub_blocks(data, pos + 1)?;
                }
                _ => return Err(invalid()),
            }
        }
        let last_delay_offset = *delays.last().ok_or_else(invalid)?;
        Ok(Self {
            frames_start: frames_start.ok_or_else(invalid)?,
            trailer: pos,
            last_delay_offset,
            delays,
        })
    }

    fn retime_last_frame(&self, data: &mut [u8], target: u64) -> Result<(), GifEncodingError> {
        let total: u64 = self
            .delays
            .iter()
            .map(|&offset| u16::from_le_bytes([data[offset], data[offset + 1]]) as u64)
            .sum();
        let last = u16::from_le_bytes([
            data[self.last_delay_offset],
            data[self.last_delay_offset + 1],
        ]) as u64;
        let adjusted = (last + target)
            .saturating_sub(total)
            .clamp(MIN_DELAY_CS, MAX_DELAY_CS) as u16;
        data[self.last_delay_offset..self.last_delay_offset + 2]
            .copy_from_slice(&adjusted.to_le_bytes());
        Ok(())
    }
}

fn skip_sub_blocks(data: &[u8], mut pos: usize) -> Result<usize, GifEncodingError> {
    loop {
        let len = *data.get(pos).ok_or_else(invalid)? as usize;
        pos += 1 + len;
        if len == 0 {
            return Ok(pos);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(width: usize, height: usize, index: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(width * height * 4);
        for y in 0..height {
            for x in 0..width {
                let value = ((x + y + index * 5) % 64) as u8;
                bytes.extend_from_slice(&[
                    (value & 3) * 85,
                    ((value >> 2) & 3) * 85,
                    255 - value,
                    255,
                ]);
            }
        }
        bytes
    }

    fn timing(path: &Path) -> (usize, u64) {
        let data = fs::read(path).unwrap();
        let layout = GifLayout::parse(&data).unwrap();
        let total = layout
            .delays
            .iter()
            .map(|&offset| u16::from_le_bytes([data[offset], data[offset + 1]]) as u64)
            .sum();
        (layout.delays.len(), total)
    }

    #[test]
    fn chunked_output_keeps_frame_count_and_duration() {
        let dir = std::env::temp_dir().join(format!("cap-gif-concat-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let (width, height, fps, count) = (48, 32, 15, 50);

        let single_path = dir.join("single.gif");
        let mut single =
            GifEncoderWrapper::new(&single_path, width as u32, height as u32, fps).unwrap();
        let chunked_path = dir.join("chunked.gif");
        let mut chunked = ParallelGifEncoder::new(
            &chunked_path,
            width as u32,
            height as u32,
            fps,
            GifQuality::default(),
            3,
            8,
        )
        .unwrap();
        for index in 0..count {
            single
                .add_frame(&frame(width, height, index), width * 4)
                .unwrap();
            chunked
                .add_frame(&frame(width, height, index), width * 4)
                .unwrap();
        }
        single.finish().unwrap();
        chunked.finish().unwrap();

        assert_eq!(timing(&chunked_path), timing(&single_path));
        let leftovers = fs::read_dir(&dir)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".chunk")
            })
            .count();
        assert_eq!(leftovers, 0);
        fs::remove_dir_all(&dir).unwrap();
    }
}
