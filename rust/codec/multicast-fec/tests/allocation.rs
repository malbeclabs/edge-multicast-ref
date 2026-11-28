use multicast_fec::{Code, Decoder, Encoder, Error};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Count;
thread_local! { static ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) }; }

unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|count| count.set(count.get().map(|n| n + 1)));
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Count = Count;

#[test]
fn allocation_free_after_construction() {
    let code = Code::new(16, 2, 1152).unwrap();
    let mut encoder = Encoder::new(code.clone()).unwrap();
    let mut decoder = Decoder::new(code.clone()).unwrap();
    let mut scratch = vec![0; code.scratch_bytes()];
    ALLOCATIONS.with(|count| count.set(Some(0)));
    for cycle in 0..100 {
        let n = [1, 9, 16][cycle % 3];
        encoder.push(&[99; 1152]).unwrap();
        encoder.reset();
        decoder.shorten(n).unwrap();
        assert_eq!(decoder.insert(0, &[], None), Err(Error::CellLength));
        for i in 0..n {
            let cell = [i + 1; 1152];
            encoder.push(&cell).unwrap();
            if i != 0 {
                decoder.insert(i, &cell, None).unwrap();
            }
        }
        assert_eq!(
            encoder.finish(|i, cell| {
                decoder.insert(i, cell, Some(n)).unwrap();
            }),
            n
        );
        assert_eq!(
            decoder.recover_into(&mut scratch, |i, cell| {
                assert_eq!(i, 0);
                assert!(cell.iter().all(|&b| b == 1));
            }),
            Ok(1)
        );
        decoder.reset();
    }
    assert_eq!(ALLOCATIONS.with(|count| count.replace(None)), Some(0));
}
