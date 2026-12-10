use std::future::Future;
use std::io;
use std::ops::Range;

use ruio_uring::buf::{BufResult, FixedBuf, IoBufMut, IoBufs};
use ruio_uring::ops::{ReadV, ReadVFixed, WriteV, WriteVFixed};
use ruio_uring::{Fd, Op, Operation};

use super::File;

impl File {
    /// Scatters a read at the file's position into owned buffers, advancing
    /// that position. As with [`Self::read`], do not overlap operations at
    /// the file's position. See [`Self::read_vectored_at`] for buffer rules.
    pub async fn read_vectored<B: IoBufMut>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
        self.vectored(|fd, polled| ReadV::new(fd, bufs).map(|op| op.polled(polled)))
            .await
    }

    /// Scatters a read from `offset` into owned buffers in order, filling
    /// each from its start up to its capacity. A short read initializes only
    /// the bytes read, without shrinking existing data. At EOF no lengths
    /// change. Returns the buffers even on error, without extending their
    /// lengths; an error does not roll back changes to existing data.
    ///
    /// For a file opened with `O_DIRECT`, each nonempty buffer and its
    /// length must meet the file's direct-I/O alignment requirements.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for overlapping writable regions, more than 1024
    /// buffers or more than `i32::MAX` total capacity. Other errors are as
    /// for [`Self::read_at`].
    pub async fn read_vectored_at<B: IoBufMut>(
        &self,
        bufs: Vec<B>,
        offset: u64,
    ) -> BufResult<usize, Vec<B>> {
        self.vectored(|fd, polled| ReadV::at(fd, bufs, offset).map(|op| op.polled(polled)))
            .await
    }

    /// Gathers a write at the file's position from owned buffers, advancing
    /// that position; see [`Self::write`] and [`Self::write_vectored_at`].
    pub fn write_vectored<B: IoBufs>(&self, bufs: B) -> impl Future<Output = BufResult<usize, B>> {
        self.vectored(move |fd, polled| WriteV::new(fd, bufs).map(|op| op.polled(polled)))
    }

    /// Gathers the initialized bytes of owned buffers in order into one
    /// write from `offset`. The write may be short. Returns the buffers
    /// even on error. For `O_DIRECT` the same alignment requirements apply
    /// as for [`Self::read_vectored_at`].
    ///
    /// # Errors
    ///
    /// `InvalidInput` for more than 1024 buffers or more than `i32::MAX`
    /// initialized bytes. Other errors are as for [`Self::write_at`].
    pub fn write_vectored_at<B: IoBufs>(
        &self,
        bufs: B,
        offset: u64,
    ) -> impl Future<Output = BufResult<usize, B>> {
        self.vectored(move |fd, polled| WriteV::at(fd, bufs, offset).map(|op| op.polled(polled)))
    }

    /// Scatters a read from `offset` into `ranges` of **one** registered
    /// buffer from this runtime. The ranges are filled in the given order.
    ///
    /// Returns the buffer even on error. On success its length extends
    /// only as far as the furthest byte read, without shrinking existing
    /// data. Gaps are not changed and may contain data from earlier uses
    /// of the registered buffer. At EOF or on error its length is unchanged.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for an empty list, empty or overlapping ranges,
    /// ranges outside the buffer's capacity, more than 1024 ranges or more
    /// than Linux's `MAX_RW_COUNT` bytes (`i32::MAX` rounded down to a
    /// page). `Unsupported` when the kernel lacks
    /// `IORING_OP_READV_FIXED`.
    pub async fn read_vectored_fixed_at(
        &self,
        buf: FixedBuf,
        ranges: &[Range<usize>],
        offset: u64,
    ) -> BufResult<usize, FixedBuf> {
        self.vectored(|fd, polled| {
            ReadVFixed::at(fd, buf, ranges, offset).map(|op| op.polled(polled))
        })
        .await
    }

    /// Gathers `ranges` of **one** registered buffer from this runtime
    /// into one write from `offset`. The ranges are written in the given
    /// order. The write may be short, and returns the buffer even on error.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for an empty list, empty ranges, ranges outside the
    /// buffer's initialized length, more than 1024 ranges or more than
    /// Linux's `MAX_RW_COUNT` bytes. `Unsupported` when the kernel lacks
    /// `IORING_OP_WRITEV_FIXED`.
    pub async fn write_vectored_fixed_at(
        &self,
        buf: FixedBuf,
        ranges: &[Range<usize>],
        offset: u64,
    ) -> BufResult<usize, FixedBuf> {
        self.vectored(|fd, polled| {
            WriteVFixed::at(fd, buf, ranges, offset).map(|op| op.polled(polled))
        })
        .await
    }

    fn vectored<B, O>(
        &self,
        make: impl FnOnce(Fd, bool) -> Result<O, (io::Error, B)>,
    ) -> impl Future<Output = BufResult<usize, B>>
    where
        O: Operation<Output = BufResult<usize, B>>,
    {
        // The constructor and the Op take turns owning the same inline
        // collection. Await the Op by reference so it stays in that slot.
        enum State<'a, M, O: Operation> {
            Prepare(&'a File, Option<M>),
            Prepared(Op<O>),
        }

        let mut state = State::Prepare(self, Some(make));
        async move {
            loop {
                match &mut state {
                    State::Prepare(file, make) => {
                        let (driver, fd, polled) = file.io_target();
                        let make = make.take().expect("operation is prepared once");
                        match make(fd, polled) {
                            Ok(op) => state = State::Prepared(driver.op(op)),
                            Err((err, buf)) => return (Err(err), buf),
                        }
                    }
                    State::Prepared(op) => return op.await,
                }
            }
        }
    }
}
