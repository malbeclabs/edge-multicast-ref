use multicast_fec::{Code, Decoder, Encoder, Error};

fn main() -> Result<(), Error> {
    let code = Code::new(2, 1, 1)?;
    let mut encoder = Encoder::new(code.clone())?;
    let mut decoder = Decoder::new(code.clone())?;
    let mut scratch = vec![0; code.scratch_bytes()];

    // Input cell 0 is lost on both blocks. The second block closes early.
    for input_bytes in [&[1, 2][..], &[9][..]] {
        for &byte in input_bytes {
            let index = encoder.push(&[byte])?;
            if index != 0 {
                decoder.insert(index, &[byte], None)?;
            }
        }
        let n = input_bytes.len() as u8;
        let mut inserted = Ok(());
        encoder.finish(|index, repair| {
            inserted = decoder.insert(index, repair, Some(n)).map(|_| ());
        });
        inserted?;
        let recovered = decoder.recover_into(&mut scratch, |index, cell| {
            assert_eq!((index, cell[0]), (0, input_bytes[0]));
            println!(
                "block of {n} recovered input cell {index} with byte {}",
                cell[0]
            );
        })?;
        assert_eq!(recovered, 1);
        decoder.reset();
    }
    Ok(())
}
