// Each byte represents a polynomial over GF(2), reduced modulo 0x11d.
const fn products() -> [[u8; 256]; 256] {
    let mut table = [[0; 256]; 256];
    let mut a = 0;
    while a < 256 {
        let mut b = 1;
        while b < 256 {
            let half = table[a][b / 2];
            table[a][b] = (half << 1)
                ^ (if half & 0x80 != 0 { 0x1d } else { 0 })
                ^ (if b % 2 != 0 { a as u8 } else { 0 });
            b += 1;
        }
        a += 1;
    }
    table
}

static PRODUCTS: [[u8; 256]; 256] = products();

const fn inverses() -> [u8; 256] {
    let mut table = [0; 256];
    let mut a = 1;
    while a < 256 {
        let mut b = 1;
        while PRODUCTS[a][b] != 1 {
            b += 1;
        }
        table[a] = b as u8;
        a += 1;
    }
    table
}

static INVERSES: [u8; 256] = inverses();

pub(crate) fn mul(a: u8, b: u8) -> u8 {
    PRODUCTS[a as usize][b as usize]
}

pub(crate) fn inverse(a: u8) -> u8 {
    debug_assert_ne!(a, 0);
    INVERSES[a as usize]
}

pub(crate) fn accumulate(dst: &mut [u8], factor: u8, src: &[u8]) {
    let products = &PRODUCTS[factor as usize];
    for (dst, &src) in dst.iter_mut().zip(src) {
        *dst ^= products[src as usize];
    }
}

// Barycentric Lagrange interpolation. Points are distinct GF(256) elements.
pub(crate) fn weights(points: &[u8], dst: &mut [u8]) {
    for (&point, weight) in points.iter().zip(dst) {
        let denominator = points
            .iter()
            .filter(|&&other| point != other)
            .fold(1, |acc, &other| mul(acc, point ^ other));
        *weight = inverse(denominator);
    }
}

pub(crate) fn coefficients(points: &[u8], weights: &[u8], x: u8, dst: &mut [u8]) {
    // Callers only evaluate at points outside the interpolation set.
    let numerator = points.iter().fold(1, |acc, &point| mul(acc, x ^ point));
    for ((dst, &point), &weight) in dst.iter_mut().zip(points).zip(weights) {
        *dst = mul(mul(numerator, inverse(x ^ point)), weight);
    }
}
