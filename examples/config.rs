//! Publish a config snapshot, update the port, then open the checked generation.
#![forbid(unsafe_code)]
use fileconcur::{FileOptions, RetryPolicy};
use std::{fs, io, time::Duration};
fn main() -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("fileconcur-config-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let result = (|| -> io::Result<()> {
        let path = dir.join("server.conf");
        let options = FileOptions::new()
            .timeout(Duration::from_secs(2))
            .retry(RetryPolicy::new(2, Duration::from_millis(5)));
        let writer = options.open(&path)?;
        writer.publish_verified(10, &[(0, b"port="), (5, b"8000\n")], 2)?;
        let expected = writer.atomic_update(|working| {
            working.write_all_at(5, b"9000")?;
            working.crc32()
        })?;
        let reader = options.verify_on_read(expected).open(&path)?;
        let mut line = [0; 10];
        reader.read()?.read_exact_at(0, &mut line)?;
        assert_eq!(&line, b"port=9000\n");
        println!("Validated configuration at CRC-32 {expected:08x}");
        Ok(())
    })();
    fs::remove_dir_all(dir)?;
    result
}
