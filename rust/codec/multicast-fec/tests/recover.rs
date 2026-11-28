use multicast_fec::{Code, Decoder, Encoder, Error, Insert};

// Independent polynomial multiplication and Gaussian elimination. The public
// codec uses interpolation and lookup tables instead.
fn multiply(mut a: u8, mut b: u8) -> u8 {
    let mut value = 0;
    while b != 0 {
        if b & 1 != 0 {
            value ^= a;
        }
        a = (a << 1) ^ if a & 128 != 0 { 0x1d } else { 0 };
        b >>= 1;
    }
    value
}

fn eliminate(rows: &mut [Vec<u8>], columns: usize) -> usize {
    let mut rank = 0;
    for col in 0..columns {
        let Some(pivot) = (rank..rows.len()).find(|&i| rows[i][col] != 0) else {
            continue;
        };
        rows.swap(rank, pivot);
        let divisor = rows[rank][col];
        let scale = (1..=255).find(|&b| multiply(divisor, b) == 1).unwrap();
        for value in &mut rows[rank] {
            *value = multiply(*value, scale);
        }
        let pivot = rows[rank].clone();
        for (i, row) in rows.iter_mut().enumerate() {
            if i == rank {
                continue;
            }
            let factor = row[col];
            for (value, &p) in row.iter_mut().zip(&pivot) {
                *value ^= multiply(factor, p);
            }
        }
        rank += 1;
    }
    rank
}

fn generator(k: usize, r: usize) -> Vec<Vec<u8>> {
    let vandermonde: Vec<Vec<u8>> = (0..k + r)
        .map(|x| {
            std::iter::successors(Some(1), |&v| Some(multiply(v, x as u8)))
                .take(k)
                .collect()
        })
        .collect();
    let mut augmented = vandermonde[..k].to_vec();
    for (i, row) in augmented.iter_mut().enumerate() {
        row.extend((0..k).map(|j| u8::from(j == i)));
    }
    assert_eq!(eliminate(&mut augmented, k), k);
    vandermonde
        .iter()
        .map(|v| {
            (0..k)
                .map(|col| (0..k).fold(0, |p, i| p ^ multiply(v[i], augmented[i][k + col])))
                .collect()
        })
        .collect()
}

#[test]
fn every_small_survivor_subset() {
    for k in 1usize..=5 {
        for r in 1usize..=3 {
            let matrix = generator(k, r);
            let code = Code::new(k as u8, r as u8, 4).unwrap();
            let mut encoder = Encoder::new(code.clone()).unwrap();
            let mut decoder = Decoder::new(code.clone()).unwrap();
            let mut scratch = vec![0; code.scratch_bytes()];
            for n in 1..=k {
                let input_cells: Vec<[u8; 4]> = (0..n)
                    .map(|i| [i as u8, (170 + i) as u8, 255 - 13 * i as u8, 0])
                    .collect();
                let indices: Vec<_> = (0..n).chain(k..k + (n * r).div_ceil(k)).collect();
                let encoded: Vec<[u8; 4]> = indices
                    .iter()
                    .map(|&i| {
                        std::array::from_fn(|byte_index| {
                            (0..n).fold(0, |p, j| {
                                p ^ multiply(matrix[i][j], input_cells[j][byte_index])
                            })
                        })
                    })
                    .collect();
                for cell in &input_cells {
                    encoder.push(cell).unwrap();
                }
                let mut produced = 0;
                encoder.finish(|i, cell| {
                    assert_eq!(cell, encoded[n + usize::from(i) - k]);
                    produced += 1;
                });
                assert_eq!(produced, indices.len() - n);
                for mask in 0..1usize << indices.len() {
                    let mut rows = Vec::new();
                    decoder.reset();
                    for (slot, &i) in indices.iter().enumerate().rev() {
                        if mask & (1 << slot) == 0 {
                            continue;
                        }
                        let extent = (i >= k).then_some(n as u8);
                        assert_eq!(
                            decoder.insert(i as u8, &encoded[slot], extent),
                            Ok(Insert::New)
                        );
                        assert_eq!(
                            decoder.insert(i as u8, &encoded[slot], extent),
                            Ok(Insert::Duplicate)
                        );
                        rows.push(matrix[i][..n].to_vec());
                    }
                    decoder.shorten(n as u8).unwrap();
                    let mut delivered = Vec::new();
                    let result = decoder.recover_into(&mut scratch, |i, cell| {
                        assert_eq!(cell, input_cells[usize::from(i)]);
                        delivered.push(usize::from(i));
                    });
                    if eliminate(&mut rows, n) < n {
                        assert_eq!(result, Err(Error::InsufficientRank));
                        assert!(delivered.is_empty());
                    } else {
                        let missing: Vec<_> = (0..n).filter(|i| mask & (1 << i) == 0).collect();
                        assert_eq!(result, Ok(missing.len() as u8));
                        assert_eq!(delivered, missing);
                        assert_eq!(
                            decoder.recover_into(&mut scratch, |_, _| panic!("repeat")),
                            Ok(0)
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn conflicting_inputs_leave_rows_and_extent_usable() {
    let code = Code::new(4, 2, 1).unwrap();
    let mut decoder = Decoder::new(code).unwrap();
    decoder.insert(1, &[42], None).unwrap();
    assert_eq!(decoder.insert(1, &[43], Some(2)), Err(Error::Conflict));
    assert!(decoder.insert(5, &[9], Some(2)).is_err()); // only repair 4 is legal
    assert!(decoder.insert(0, &[], Some(2)).is_err());
    assert!(decoder.insert(6, &[9], Some(2)).is_err());
    assert_eq!(decoder.shorten(1), Err(Error::Conflict));
    decoder.shorten(3).unwrap();
    assert_eq!(decoder.shorten(2), Err(Error::Conflict));
    assert_eq!(decoder.insert(3, &[77], None), Err(Error::Conflict));
    assert_eq!(decoder.insert(1, &[42], None), Ok(Insert::Duplicate));
    decoder.insert(0, &[41], None).unwrap();
    assert_eq!(
        decoder.recover_into(&mut [0], |_, _| panic!()),
        Err(Error::InsufficientRank)
    );
    decoder.insert(2, &[43], None).unwrap();
    assert_eq!(decoder.recover_into(&mut [0], |_, _| panic!()), Ok(0));
    decoder.reset();
    assert!(decoder.shorten(0).is_err());
    assert!(decoder.shorten(5).is_err());
    assert!(decoder.insert(4, &[3], None).is_err()); // no repair extent yet
}

#[test]
fn short_scratch_does_not_consume_recovery() {
    let mut decoder = Decoder::new(Code::new(2, 1, 1).unwrap()).unwrap();
    decoder.insert(2, &[3], Some(1)).unwrap();
    assert!(decoder.recover_into(&mut [], |_, _| panic!()).is_err());
    assert_eq!(
        decoder.recover_into(&mut [0], |i, bytes| {
            assert_eq!((i, bytes), (0, &[1][..]));
        }),
        Ok(1)
    );
    assert_eq!(decoder.insert(0, &[2], None), Err(Error::Conflict));
    assert_eq!(decoder.insert(0, &[1], None), Ok(Insert::Duplicate));
}

#[test]
fn high_field_points_match_independent_polynomial() {
    // Evaluate a polynomial of degree K-1 directly in the reference field.
    // Roots at the virtual zero rows make the same oracle valid after shortening.
    let code = Code::new(200, 55, 1).unwrap();
    for n in [200u8, 173] {
        let evaluate = |x: u8| {
            let mut value = 1;
            for coefficient in 1..n {
                value = multiply(value, x) ^ coefficient;
            }
            for root in n..200 {
                value = multiply(value, x ^ root);
            }
            value
        };
        let mut encoder = Encoder::new(code.clone()).unwrap();
        let mut decoder = Decoder::new(code.clone()).unwrap();
        let missing = [1, n / 2, n - 1];
        for index in 0..n {
            let cell = [evaluate(index)];
            assert_eq!(encoder.push(&cell), Ok(index));
            if !missing.contains(&index) {
                decoder.insert(index, &cell, None).unwrap();
            }
        }
        let repairs = (u16::from(n) * 55).div_ceil(200) as u8;
        let mut seen = 0;
        assert_eq!(
            encoder.finish(|index, bytes| {
                assert_eq!(index, 200 + seen);
                assert_eq!(bytes, [evaluate(index)]);
                seen += 1;
            }),
            n
        );
        assert_eq!(seen, repairs);
        for index in (200..200 + repairs).rev().take(missing.len()) {
            decoder.insert(index, &[evaluate(index)], Some(n)).unwrap();
        }
        let mut recovered = Vec::new();
        assert_eq!(
            decoder.recover_into(&mut [0], |index, bytes| {
                assert_eq!(bytes, [evaluate(index)]);
                recovered.push(index);
            }),
            Ok(3)
        );
        assert_eq!(recovered, missing);
    }
}
