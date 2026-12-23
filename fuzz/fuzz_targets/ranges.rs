#![no_main]
#![forbid(unsafe_code)]
use fileconcur::{FileOptions, PathFile};
use libfuzzer_sys::fuzz_target;
use std::{env, fs, io::ErrorKind, sync::OnceLock};

fn fixture() -> &'static PathFile {
    static FILE: OnceLock<PathFile> = OnceLock::new();
    FILE.get_or_init(|| {
        let dir = env::temp_dir().join(format!("fileconcur-fuzz-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let file = FileOptions::new()
            .stripes(4)
            .block_size(7)
            .open(dir.join("bytes"))
            .unwrap();
        file.create_or_write().unwrap().set_len(64).unwrap();
        file
    })
}
fn point(byte: u8) -> u64 {
    if byte == 255 {
        u64::MAX
    } else {
        u64::from(byte % 67)
    }
}
fuzz_target!(|input: &[u8]| {
    let [offset, count, rest @ ..] = input else {
        return;
    };
    let mut mask = [false; 64];
    let ranges: Vec<_> = rest
        .chunks_exact(2)
        .take(16)
        .map(|p| point(p[0])..point(p[1]))
        .collect();
    let valid = !ranges.is_empty() && ranges.iter().all(|r| r.start < r.end && r.end <= 64);
    let file = fixture();
    let result = file.write_ranges(&ranges);
    if !valid {
        assert!(matches!(result,Err(e) if e.kind()==ErrorKind::InvalidInput));
        return;
    }
    for r in &ranges {
        mask[r.start as usize..r.end as usize].fill(true);
    }
    let mut w = result.unwrap();
    let pos = point(*offset);
    let len = (count % 16 + 1) as usize;
    let allowed = pos
        .checked_add(len as u64)
        .is_some_and(|end| end <= 64 && mask[pos as usize..end as usize].iter().all(|b| *b));
    let mut image = [0; 64];
    let mut readback = [0; 16];
    let mut expected = fs::read(file.path()).unwrap();
    let payload = [*count; 16];
    let written = w.write_all_at(pos, &payload[..len]);
    let read = w.read_exact_at(pos, &mut readback[..len]);
    if allowed {
        written.unwrap();
        read.unwrap();
        assert_eq!(&payload[..len], &readback[..len]);
        expected[pos as usize..pos as usize + len].copy_from_slice(&payload[..len]);
    } else {
        assert_eq!(written.unwrap_err().kind(), ErrorKind::InvalidInput);
        assert_eq!(read.unwrap_err().kind(), ErrorKind::InvalidInput);
    }
    drop(w);
    file.read().unwrap().read_exact_at(0, &mut image).unwrap();
    assert_eq!(image.as_slice(), expected);
});
