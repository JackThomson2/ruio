//! Compares directory refill strategies on native macOS.
//! Run with `cargo run --release --locked -p ruio --example dir_walk_speed`.

#[cfg(ruio_kqueue)]
#[path = "speed/cpu.rs"]
mod cpu;

#[cfg(ruio_kqueue)]
mod timed {
    use std::ffi::OsStr;
    use std::fs;
    use std::hash::{DefaultHasher, Hash, Hasher};
    use std::io;
    use std::os::unix::fs::{DirBuilderExt, symlink};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use ruio::fs::{FileType, read_dir, read_dir_with_file_type};

    use super::cpu;

    const SUBDIRS: usize = 24;
    const LEAVES: usize = 145;
    const WARMUPS: usize = 3;
    const RUNS: usize = 6;

    struct Fixture(PathBuf);

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone, Copy)]
    enum Kind {
        File,
        Dir,
        Link,
    }

    fn kind(file_type: FileType) -> io::Result<Kind> {
        if file_type.is_file() {
            Ok(Kind::File)
        } else if file_type.is_dir() {
            Ok(Kind::Dir)
        } else if file_type.is_symlink() {
            Ok(Kind::Link)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected file type",
            ))
        }
    }

    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    struct Walk {
        entries: usize,
        checksum: u64,
        by_type: [(usize, u64); 3],
    }

    impl Walk {
        fn record(&mut self, directory: usize, name: &OsStr, kind: Option<Kind>) {
            let mut hash = DefaultHasher::new();
            (directory, name).hash(&mut hash);
            // The order returned by read_dir is not part of the comparison.
            let sum = hash.finish();
            self.entries += 1;
            self.checksum = self.checksum.wrapping_add(sum);
            if let Some(kind) = kind {
                let (entries, checksum) = &mut self.by_type[kind as usize];
                *entries += 1;
                *checksum = checksum.wrapping_add(sum);
            }
        }
    }

    fn fixture() -> io::Result<(Fixture, Vec<PathBuf>, Walk)> {
        let path = std::env::temp_dir().join(format!("ruio-dir-walk-speed-{}", std::process::id()));
        // Only register cleanup after creating a private directory of our own.
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        let fixture = Fixture(path);
        let mut dirs = vec![fixture.0.clone()];
        let mut expected = Walk::default();
        for index in 0..SUBDIRS {
            let name = format!("dir-{index:02}");
            let path = fixture.0.join(&name);
            fs::create_dir(&path)?;
            dirs.push(path);
            expected.record(0, name.as_ref(), Some(Kind::Dir));
        }
        for (directory, path) in dirs.iter().enumerate() {
            for index in 0..LEAVES {
                let name = format!("entry-{index:03}");
                let child = path.join(&name);
                let kind = if index % 9 == 0 {
                    symlink("missing", child)?;
                    Kind::Link
                } else {
                    fs::File::create_new(child)?;
                    Kind::File
                };
                expected.record(directory, name.as_ref(), Some(kind));
            }
        }
        Ok((fixture, dirs, expected))
    }

    #[derive(Clone, Copy, Debug)]
    enum Method {
        NamesOnly,
        PerEntryType,
        BatchType,
    }

    struct Timing {
        wall: Duration,
        cpu: f64,
        first: Duration,
    }

    async fn measure(method: Method, dirs: &[PathBuf], mut expected: Walk) -> io::Result<Timing> {
        let mut walk = Walk::default();
        let mut first = None;
        let cpu_start = cpu::seconds()?;
        let start = Instant::now();
        // Use the generated directory list in all modes. The names-only
        // control does not consult metadata to find directories to descend.
        for (directory, path) in dirs.iter().enumerate() {
            match method {
                Method::NamesOnly | Method::PerEntryType => {
                    let mut reader = read_dir(path).await?;
                    while let Some(entry) = reader.next_entry().await? {
                        let file_type = if matches!(method, Method::PerEntryType) {
                            Some(entry.file_type().await?)
                        } else {
                            None
                        };
                        first.get_or_insert_with(|| start.elapsed());
                        walk.record(
                            directory,
                            &entry.file_name(),
                            file_type.map(kind).transpose()?,
                        );
                    }
                }
                Method::BatchType => {
                    let mut reader = read_dir_with_file_type(path).await?;
                    while let Some(item) = reader.next_entry().await? {
                        let file_type = item.file_type?;
                        first.get_or_insert_with(|| start.elapsed());
                        walk.record(directory, &item.entry.file_name(), Some(kind(file_type)?));
                    }
                }
            }
        }
        let wall = start.elapsed();
        let cpu = cpu::seconds()? - cpu_start;
        if matches!(method, Method::NamesOnly) {
            expected.by_type = Default::default();
        }
        if walk != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{method:?}: got {walk:?}, expected {expected:?}"),
            ));
        }
        let first =
            first.ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "empty walk"))?;
        Ok(Timing { wall, cpu, first })
    }

    pub(super) async fn run() -> io::Result<()> {
        let (_fixture, dirs, expected) = fixture()?;
        let mut methods = [Method::NamesOnly, Method::PerEntryType, Method::BatchType];
        let mut samples = Vec::with_capacity(RUNS * methods.len());
        for round in 0..WARMUPS + RUNS {
            for method in methods {
                let timing = measure(method, &dirs, expected).await?;
                if round >= WARMUPS {
                    samples.push((round - WARMUPS + 1, method, timing));
                }
            }
            methods.rotate_left(1);
        }
        let [files, dirs, links] = expected.by_type.map(|(count, _)| count);
        println!(
            "Warm tree: {} entries ({files} files, {dirs} dirs, {links} links), name checksum {:016x}",
            expected.entries, expected.checksum,
        );
        for (round, method, time) in samples {
            println!(
                "{round} {method:12?} {:8.3} ms wall, {:8.3} ms process CPU, {:8.1} µs first entry",
                time.wall.as_secs_f64() * 1e3,
                time.cpu * 1e3,
                time.first.as_secs_f64() * 1e6,
            );
        }
        Ok(())
    }
}

#[cfg(ruio_kqueue)]
#[ruio::main]
async fn main() -> std::io::Result<()> {
    timed::run().await
}

#[cfg(not(ruio_kqueue))]
fn main() {
    println!("dir_walk_speed needs ruio's macOS kqueue backend");
}
