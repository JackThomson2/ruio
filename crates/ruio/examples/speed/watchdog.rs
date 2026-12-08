use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::time::Duration;

/// Time out the join, not the I/O: repolling a read at its deadline could
/// mask a missing wake. A slow but progressing sample is still valid.
pub(super) async fn run<T: 'static, F: Future<Output = io::Result<T>> + 'static>(
    label: &str,
    total: usize,
    work: impl FnOnce(Rc<Cell<usize>>) -> F,
) -> io::Result<T> {
    let progress = Rc::new(Cell::new(0));
    let mut task = ruio::spawn(work(progress.clone()));
    loop {
        let before = progress.get();
        match ruio::time::timeout(Duration::from_secs(15), &mut task).await {
            Ok(result) => return result.map_err(io::Error::other)?,
            Err(_) if progress.get() != before => continue,
            Err(_) => {
                task.abort();
                let _ = task.await;
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("{label}: no progress after {before} of {total} (including warmup)"),
                ));
            }
        }
    }
}
