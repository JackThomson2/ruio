use std::ops::Range;

use super::{IoBuf, IoBufMut};

const INITIAL: [u8; 4] = [0x11, 0x22, 0x33, 0x44];
const CAPACITY: usize = INITIAL.len();

// Keep a nonzero pattern even in the spare bytes so we can detect both
// missing zeroes in a gap and stray writes beyond the initialized prefix.
struct Backing {
    bytes: Box<[u8; CAPACITY]>,
    init: usize,
    total: usize,
}

// SAFETY: the boxed array stays in place while Backing moves. The reported
// lengths satisfy init <= total <= CAPACITY, and every byte is readable.
unsafe impl IoBuf for Backing {
    fn stable_ptr(&self) -> *const u8 {
        self.bytes.as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.init
    }

    fn bytes_total(&self) -> usize {
        self.total
    }
}

// SAFETY: the same array is writable, and set_init only extends the prefix
// to the length the caller supplied.
unsafe impl IoBufMut for Backing {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.bytes.as_mut_ptr()
    }

    unsafe fn set_init(&mut self, pos: usize) {
        assert!(pos <= self.total);
        self.init = self.init.max(pos);
    }
}

fn up_to(max: usize) -> usize {
    let n = usize::from(kani::any::<u8>());
    kani::assume(n <= max);
    n
}

// Model each view directly in backing coordinates. Some marks a slot
// holding initialized data; shrinking discards slots beyond capacity.
fn check_view(
    view: &mut impl IoBufMut,
    base: *const u8,
    slots: &[Option<u8>; CAPACITY],
    capacity: usize,
    range: &Range<usize>,
) -> Range<usize> {
    let start = range.start.min(capacity);
    let mut total = 0;
    let mut init = 0;
    for (index, slot) in slots.iter().enumerate() {
        if index < capacity && range.contains(&index) {
            total += 1;
            init += usize::from(slot.is_some());
        }
    }
    assert_eq!(view.bytes_total(), total);
    assert_eq!(view.bytes_init(), init);
    assert_eq!(view.stable_ptr(), base.wrapping_add(start));
    assert_eq!(view.stable_mut_ptr().cast_const(), base.wrapping_add(start));
    start..start + total
}

#[kani::proof]
#[kani::unwind(5)] // Four slots plus the loop exit.
fn slice_initialization_matches_byte_model() {
    let init = up_to(CAPACITY);
    let outer_start = up_to(CAPACITY);
    let outer = outer_start..outer_start + up_to(CAPACITY - outer_start);
    let inner_start = up_to(outer.len());
    let inner = inner_start..inner_start + up_to(outer.len() - inner_start);
    let nested_range = outer.start + inner.start..outer.start + inner.end;

    let backing = Backing {
        bytes: Box::new(INITIAL),
        init,
        total: CAPACITY,
    };
    let base = backing.stable_ptr();
    let mut slots = [None; CAPACITY];
    for (index, slot) in slots.iter_mut().enumerate() {
        if index < init {
            *slot = Some(INITIAL[index]);
        }
    }
    let mut slice = backing.slice(outer.clone());
    check_view(&mut slice, base, &slots, CAPACITY, &outer);
    let mut nested = slice.slice(inner);
    check_view(&mut nested, base, &slots, CAPACITY, &nested_range);

    // Keep the allocation so even writes outside the new logical capacity
    // can be detected. This includes shrinking below either slice's start.
    let total = up_to(CAPACITY);
    let backing = nested.get_mut().get_mut();
    backing.total = total;
    backing.init = init.min(total);
    for (index, slot) in slots.iter_mut().enumerate() {
        if index >= total {
            *slot = None;
        }
    }
    check_view(nested.get_mut(), base, &slots, total, &outer);
    let visible = check_view(&mut nested, base, &slots, total, &nested_range);

    let len = up_to(visible.len());
    let payload: [u8; CAPACITY] = kani::any();
    let ptr = nested.stable_mut_ptr();
    for (index, byte) in payload.into_iter().enumerate() {
        if index < len {
            // SAFETY: the checked view has room for all len bytes.
            unsafe { ptr.add(index).write(byte) };
        }
    }
    // SAFETY: the first len bytes of the checked view were just written.
    unsafe { nested.set_init(len) };

    let written = visible.start..visible.start + len;
    for (index, slot) in slots.iter_mut().enumerate() {
        if written.contains(&index) {
            *slot = Some(payload[index - written.start]);
        } else if !written.is_empty() && index < written.start && slot.is_none() {
            *slot = Some(0);
        }
    }

    check_view(&mut nested, base, &slots, total, &nested_range);
    check_view(nested.get_mut(), base, &slots, total, &outer);
    let backing = nested.into_inner().into_inner();
    let mut expected_init = 0;
    for (index, slot) in slots.into_iter().enumerate() {
        expected_init += usize::from(slot.is_some());
        assert_eq!(backing.bytes[index], slot.unwrap_or(INITIAL[index]));
    }
    assert_eq!(backing.bytes_init(), expected_init);
    assert_eq!(backing.bytes_total(), total);
}
