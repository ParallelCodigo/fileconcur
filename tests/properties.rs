//! Deterministic, finite-domain property checks against a byte-by-byte model.
#![forbid(unsafe_code)]

use fileconcur::FileOptions;
use std::{
    env, fs,
    io::{self, ErrorKind},
    path::PathBuf,
};

struct Fixture(PathBuf);
impl Fixture {
    fn fresh(label: &str) -> io::Result<Self> {
        let path = env::temp_dir().join(format!("fileconcur-{label}-{}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn stream(seed: u64) -> impl FnMut(u64) -> u64 {
    let mut n = seed;
    move |bound| {
        n = n
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (n >> 32) % bound
    }
}

#[test]
fn interval_union_matches_byte_mask_in_either_order() -> io::Result<()> {
    let root = Fixture::fresh("ranges")?;
    let file = FileOptions::new()
        .block_size(5)
        .stripes(3)
        .open(root.0.join("bytes"))?;
    file.create_or_write()?.set_len(64)?;
    let mut random = stream(0x780756feed);
    let mut image = [0u8; 64];
    for round in 0..192 {
        let mut intervals = Vec::new();
        let mut mask = [false; 64];
        for _ in 0..1 + random(8) {
            let start = random(64);
            let end = (start + 1 + random(16)).min(64);
            intervals.push(start..end);
            mask[start as usize..end as usize].fill(true);
        }
        match round % 8 {
            0 => intervals.clear(),
            1 => intervals.push(9..9),
            2 => intervals.push(62..65),
            3 => intervals.push(u64::MAX - 2..u64::MAX),
            _ => {}
        }
        let result = file.write_ranges(&intervals);
        if round % 8 < 4 {
            assert!(matches!(result,Err(ref e) if e.kind()==ErrorKind::InvalidInput));
        } else {
            let mut lease = result?;
            for _ in 0..24 {
                let pos = random(64) as usize;
                let len = random(9) as usize + 1;
                let allowed = pos + len <= 64 && mask[pos..pos + len].iter().all(|b| *b);
                let bytes = [random(256) as u8; 9];
                let written = lease.write_all_at(pos as u64, &bytes[..len]);
                if allowed {
                    written?;
                    image[pos..pos + len].copy_from_slice(&bytes[..len]);
                } else {
                    assert_eq!(written.unwrap_err().kind(), ErrorKind::InvalidInput);
                }
            }
            assert!(lease.write_all_at(u64::MAX, &[0]).is_err());
            drop(lease);
            intervals.reverse();
            let reader = file.read_ranges(&intervals)?;
            for (index, &allowed) in mask.iter().enumerate() {
                let mut buf = [0];
                let read = reader.read_exact_at(index as u64, &mut buf);
                if allowed {
                    read?;
                    assert_eq!(buf[0], image[index]);
                } else {
                    assert_eq!(read.unwrap_err().kind(), ErrorKind::InvalidInput);
                }
            }
        }
        assert_eq!(fs::read(file.path())?, image);
    }
    Ok(())
}

#[test]
fn invalid_batches_are_rejected_before_mutation() -> io::Result<()> {
    let root = Fixture::fresh("batches")?;
    let file = FileOptions::new().open(root.0.join("bytes"))?;
    let mut writer = file.create_or_write()?;
    writer.set_len(64)?;
    let mut random = stream(0x7ec0ffee);
    let mut image = [0; 64];
    for i in 0..256 {
        let payload = [i as u8; 8];
        let a = random(57);
        let b = if i % 4 == 0 { a + 1 } else { random(70) };
        let mut regions = [(a, payload.as_slice()), (b, &payload[..4])];
        if i % 2 == 0 {
            regions.reverse();
        }
        let result = writer.write_disjoint(&regions, 2);
        if b + 4 <= 64 && (a + 8 <= b || b + 4 <= a) {
            result?;
            for (offset, bytes) in regions {
                let start = offset as usize;
                image[start..start + bytes.len()].copy_from_slice(bytes);
            }
        } else {
            assert!(result.is_err());
        }
        let mut actual = [0; 64];
        writer.read_exact_at(0, &mut actual)?;
        assert_eq!(actual, image);
    }
    Ok(())
}
