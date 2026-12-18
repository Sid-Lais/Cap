use cap_enc_gif::{DEFAULT_CHUNK_FRAMES, GifEncoderWrapper, GifQuality, ParallelGifEncoder};
use std::{error::Error, io, path::PathBuf, time::Instant};

const USAGE: &str = "usage: parallel-benchmark <frames.rgba> <width> <height> <fps> <single|parallel> <output.gif> [workers] [chunk_frames]";

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 6 {
        return Err(io::Error::other(USAGE).into());
    }
    let raw = std::fs::read(&args[0])?;
    let width: usize = args[1].parse()?;
    let height: usize = args[2].parse()?;
    let fps: u32 = args[3].parse()?;
    let output = PathBuf::from(&args[5]);
    let frame_len = width * height * 4;
    let frames: Vec<&[u8]> = raw.chunks_exact(frame_len).collect();

    let start = Instant::now();
    match args[4].as_str() {
        "single" => {
            let mut encoder = GifEncoderWrapper::new(&output, width as u32, height as u32, fps)?;
            for frame in &frames {
                encoder.add_frame_owned(frame.to_vec(), width * 4)?;
            }
            encoder.finish()?;
        }
        "parallel" => {
            let workers = args.get(6).map_or(Ok(4), |value| value.parse())?;
            let chunk = args
                .get(7)
                .map_or(Ok(DEFAULT_CHUNK_FRAMES), |value| value.parse())?;
            let mut encoder = ParallelGifEncoder::new(
                &output,
                width as u32,
                height as u32,
                fps,
                GifQuality::default(),
                workers,
                chunk,
            )?;
            for frame in &frames {
                encoder.add_frame_owned(frame.to_vec(), width * 4)?;
            }
            encoder.finish()?;
        }
        _ => return Err(io::Error::other(USAGE).into()),
    }
    let elapsed = start.elapsed().as_secs_f64();
    println!("{elapsed:.3},{}", std::fs::metadata(output)?.len());
    Ok(())
}
