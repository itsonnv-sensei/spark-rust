// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Các hàm java_log1p, java_sinh, java_cosh, java_hypot, java_atan2 theo fdlibm 5.3:
//
// ====================================================
// Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//
// Developed at SunPro, a Sun Microsystems, Inc. business.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.
// ====================================================

//! Hàm toán siêu việt, giống từng bit `StrictMath` của Java, tức fdlibm 5.3.

use std::f64::consts::{FRAC_PI_2, FRAC_PI_4, PI};
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float64Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Float64Type};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::position::java_log;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::Float64;

    if call.mode != EvalMode::Legacy || call.data_type != Float64 {
        return Err(call.unsupported());
    }
    let kernel = match (call.function, call.arg_types().as_slice()) {
        // exp, expm1, asin, acos, atan của crate libm trùng từng bước với fdlibm 5.3
        (Function::Exp, [Float64]) => MathKernel::Unary(libm::exp),
        (Function::Expm1, [Float64]) => MathKernel::Unary(libm::expm1),
        (Function::Asin, [Float64]) => MathKernel::Unary(libm::asin),
        (Function::Acos, [Float64]) => MathKernel::Unary(libm::acos),
        (Function::Atan, [Float64]) => MathKernel::Unary(libm::atan),
        (Function::Sinh, [Float64]) => MathKernel::Unary(java_sinh),
        (Function::Cosh, [Float64]) => MathKernel::Unary(java_cosh),
        (Function::Asinh, [Float64]) => MathKernel::Unary(spark_asinh),
        (Function::Acosh, [Float64]) => MathKernel::Unary(spark_acosh),
        (Function::Atanh, [Float64]) => MathKernel::Unary(spark_atanh),
        (Function::Log1p, [Float64]) => MathKernel::Log1p,
        (Function::Pow, [Float64, Float64]) => MathKernel::Binary(java_pow),
        (Function::Atan2, [Float64, Float64]) => MathKernel::Binary(spark_atan2),
        (Function::Hypot, [Float64, Float64]) => MathKernel::Binary(java_hypot),
        (Function::Logarithm, [Float64, Float64]) => MathKernel::Logarithm,
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(false, kernel))
}

#[derive(Debug, Clone, Copy)]
enum MathKernel {
    Unary(fn(f64) -> f64),
    Binary(fn(f64, f64) -> f64),
    /// Trả null khi đối số không lớn hơn -1.
    Log1p,
    /// `log(cơ số, x)`, null khi một trong hai không dương.
    Logarithm,
}

impl Kernel for MathKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let column = |index: usize| {
            args.get(index)
                .and_then(|array| array.as_primitive_opt::<Float64Type>())
                .ok_or_else(|| EngineError::internal("hàm toán thiếu đối số DOUBLE"))
        };
        let first = column(0)?;
        let result: Float64Array = match *self {
            MathKernel::Unary(function) => first.unary(function),
            MathKernel::Log1p => first
                .iter()
                // NaN không thoả điều kiện nên vẫn được tính như Spark
                .map(|v| v.and_then(|x| if x <= -1.0 { None } else { Some(java_log1p(x)) }))
                .collect(),
            MathKernel::Binary(function) => {
                let second = column(1)?;
                first
                    .iter()
                    .zip(second.iter())
                    .map(|(a, b)| Some(function(a?, b?)))
                    .collect()
            }
            MathKernel::Logarithm => {
                let second = column(1)?;
                first
                    .iter()
                    .zip(second.iter())
                    .map(|(base, x)| spark_logarithm(base?, x?))
                    .collect()
            }
        };
        Ok(Arc::new(result))
    }
}

/// `Logarithm` của Spark.
fn spark_logarithm(base: f64, x: f64) -> Option<f64> {
    if base <= 0.0 || x <= 0.0 {
        None
    } else {
        Some(java_log(x) / java_log(base))
    }
}

/// `ExpressionImplUtils.asinh` của Spark.
fn spark_asinh(x: f64) -> f64 {
    let ax = x.abs();
    let limit = f64::from(1u32 << 28);
    let w = if !ax.is_finite() || ax < 1.0 / limit {
        ax
    } else if ax > limit {
        java_log(ax) + java_log(2.0)
    } else if ax > 2.0 {
        java_log(2.0 * ax + 1.0 / ((x * x + 1.0).sqrt() + ax))
    } else {
        let t = x * x;
        java_log1p(ax + t / (1.0 + (1.0 + t).sqrt()))
    };
    w.copysign(x)
}

/// `ExpressionImplUtils.acosh` của Spark.
fn spark_acosh(x: f64) -> f64 {
    if x < 1.0 {
        f64::NAN
    } else if x >= f64::from(1u32 << 28) {
        java_log(x) + java_log(2.0)
    } else if x == 1.0 {
        0.0
    } else if x > 2.0 {
        java_log(2.0 * x - 1.0 / (x + (x * x - 1.0).sqrt()))
    } else {
        let t = x - 1.0;
        java_log1p(t + (2.0 * t + t * t).sqrt())
    }
}

/// `Atanh` của Spark.
fn spark_atanh(x: f64) -> f64 {
    0.5 * (java_log1p(x) - java_log1p(-x))
}

/// `Atan2` của Spark cộng 0.0 để đổi -0.0 thành 0.0 trước khi tính.
fn spark_atan2(y: f64, x: f64) -> f64 {
    java_atan2(y + 0.0, x + 0.0)
}

/// `StrictMath.pow`. Khác C99 ở chỗ 1 mũ NaN và cộng trừ 1 mũ vô cực đều là NaN.
fn java_pow(x: f64, y: f64) -> f64 {
    if y == 0.0 {
        1.0
    } else if x.is_nan() || y.is_nan() {
        x + y
    } else if y.is_infinite() && x.abs() == 1.0 {
        f64::NAN
    } else {
        libm::pow(x, y)
    }
}

fn high(x: f64) -> i32 {
    (x.to_bits() >> 32) as i32
}

fn low(x: f64) -> u32 {
    x.to_bits() as u32
}

fn with_high(x: f64, word: i32) -> f64 {
    f64::from_bits((u64::from(word as u32) << 32) | u64::from(low(x)))
}

/// Số có nửa cao là `word`, nửa thấp bằng 0.
fn from_high(word: i32) -> f64 {
    f64::from_bits(u64::from(word as u32) << 32)
}

const LN2_HI: f64 = f64::from_bits(0x3fe6_2e42_fee0_0000);
const LN2_LO: f64 = f64::from_bits(0x3dea_39ef_3579_3c76);
const LP: [f64; 7] = [
    f64::from_bits(0x3fe5_5555_5555_5593),
    f64::from_bits(0x3fd9_9999_9997_fa04),
    f64::from_bits(0x3fd2_4924_9422_9359),
    f64::from_bits(0x3fcc_71c5_1d8e_78af),
    f64::from_bits(0x3fc7_4664_96cb_03de),
    f64::from_bits(0x3fc3_9a09_d078_c69f),
    f64::from_bits(0x3fc2_f112_df3e_5244),
];

/// `s_log1p.c` của fdlibm 5.3. Bản trong crate libm rút gọn đối số theo cách khác.
fn java_log1p(x: f64) -> f64 {
    let hx = high(x);
    let ax = hx & 0x7fff_ffff;
    let mut k = 1i32;
    let mut hu = 0i32;
    let mut f = 0.0;
    let mut c = 0.0;
    if hx < 0x3fda_827a {
        if ax >= 0x3ff0_0000 {
            return if x == -1.0 {
                f64::NEG_INFINITY
            } else {
                f64::NAN
            };
        }
        if ax < 0x3e20_0000 {
            return if ax < 0x3c90_0000 { x } else { x - x * x * 0.5 };
        }
        if hx > 0 || hx <= 0xbfd2_bec3_u32 as i32 {
            k = 0;
            f = x;
            hu = 1;
        }
    }
    if hx >= 0x7ff0_0000 {
        return x + x;
    }
    if k != 0 {
        let mut u;
        if hx < 0x4340_0000 {
            u = 1.0 + x;
            hu = high(u);
            k = (hu >> 20) - 1023;
            c = if k > 0 { 1.0 - (u - x) } else { x - (u - 1.0) };
            c /= u;
        } else {
            u = x;
            hu = high(u);
            k = (hu >> 20) - 1023;
            c = 0.0;
        }
        hu &= 0x000f_ffff;
        if hu < 0x6a09e {
            u = with_high(u, hu | 0x3ff0_0000);
        } else {
            k += 1;
            u = with_high(u, hu | 0x3fe0_0000);
            hu = (0x0010_0000 - hu) >> 2;
        }
        f = u - 1.0;
    }
    let hfsq = 0.5 * f * f;
    let dk = f64::from(k);
    if hu == 0 {
        if f == 0.0 {
            if k == 0 {
                return 0.0;
            }
            c += dk * LN2_LO;
            return dk * LN2_HI + c;
        }
        let r = hfsq * (1.0 - 0.666_666_666_666_666_6 * f);
        return if k == 0 {
            f - r
        } else {
            dk * LN2_HI - ((r - (dk * LN2_LO + c)) - f)
        };
    }
    let s = f / (2.0 + f);
    let z = s * s;
    let r = z
        * (LP[0] + z * (LP[1] + z * (LP[2] + z * (LP[3] + z * (LP[4] + z * (LP[5] + z * LP[6]))))));
    if k == 0 {
        f - (hfsq - s * (hfsq + r))
    } else {
        dk * LN2_HI - ((hfsq - (s * (hfsq + r) + (dk * LN2_LO + c))) - f)
    }
}

/// Ngưỡng tràn của `exp`, nửa thấp của số có nửa cao 0x408633ce.
const OVERFLOW_LOW: u32 = 0x8fb9_f87d;

fn below_overflow(x: f64, ix: i32) -> bool {
    ix < 0x4086_33ce || (ix == 0x4086_33ce && low(x) <= OVERFLOW_LOW)
}

/// `e_sinh.c` của fdlibm 5.3.
fn java_sinh(x: f64) -> f64 {
    let jx = high(x);
    let ix = jx & 0x7fff_ffff;
    if ix >= 0x7ff0_0000 {
        return x + x;
    }
    let h = if jx < 0 { -0.5 } else { 0.5 };
    if ix < 0x4036_0000 {
        if ix < 0x3e30_0000 {
            return x;
        }
        let t = libm::expm1(x.abs());
        return if ix < 0x3ff0_0000 {
            h * (2.0 * t - t * t / (t + 1.0))
        } else {
            h * (t + t / (t + 1.0))
        };
    }
    if ix < 0x4086_2e42 {
        return h * libm::exp(x.abs());
    }
    if below_overflow(x, ix) {
        let w = libm::exp(0.5 * x.abs());
        let t = h * w;
        return t * w;
    }
    x * 1.0e307
}

/// `e_cosh.c` của fdlibm 5.3.
fn java_cosh(x: f64) -> f64 {
    let ix = high(x) & 0x7fff_ffff;
    if ix >= 0x7ff0_0000 {
        return x * x;
    }
    if ix < 0x3fd6_2e43 {
        let t = libm::expm1(x.abs());
        let w = 1.0 + t;
        return if ix < 0x3c80_0000 {
            w
        } else {
            1.0 + (t * t) / (w + w)
        };
    }
    if ix < 0x4036_0000 {
        let t = libm::exp(x.abs());
        return 0.5 * t + 0.5 / t;
    }
    if ix < 0x4086_2e42 {
        return 0.5 * libm::exp(x.abs());
    }
    if below_overflow(x, ix) {
        let w = libm::exp(0.5 * x.abs());
        let t = 0.5 * w;
        return t * w;
    }
    f64::INFINITY
}

/// `e_hypot.c` của fdlibm 5.3, giữ cả cách xử lý số dưới chuẩn của bản gốc.
fn java_hypot(x: f64, y: f64) -> f64 {
    let mut ha = high(x) & 0x7fff_ffff;
    let mut hb = high(y) & 0x7fff_ffff;
    let (mut a, mut b) = if hb > ha {
        std::mem::swap(&mut ha, &mut hb);
        (y, x)
    } else {
        (x, y)
    };
    a = with_high(a, ha);
    b = with_high(b, hb);
    if ha - hb > 0x03c0_0000 {
        return a + b;
    }
    let mut k = 0i32;
    if ha > 0x5f30_0000 {
        if ha >= 0x7ff0_0000 {
            let mut w = a + b;
            if ((ha & 0x000f_ffff) as u32 | low(a)) == 0 {
                w = a;
            }
            if ((hb ^ 0x7ff0_0000) as u32 | low(b)) == 0 {
                w = b;
            }
            return w;
        }
        ha -= 0x2580_0000;
        hb -= 0x2580_0000;
        k += 600;
        a = with_high(a, ha);
        b = with_high(b, hb);
    }
    if hb < 0x20b0_0000 {
        if hb <= 0x000f_ffff {
            if (hb as u32 | low(b)) == 0 {
                return a;
            }
            let scale = from_high(0x7fd0_0000);
            b *= scale;
            a *= scale;
            k -= 1022;
        } else {
            ha += 0x2580_0000;
            hb += 0x2580_0000;
            k -= 600;
            a = with_high(a, ha);
            b = with_high(b, hb);
        }
    }
    let mut w = a - b;
    w = if w > b {
        let t1 = from_high(ha);
        let t2 = a - t1;
        (t1 * t1 - (b * (-b) - t2 * (a + t1))).sqrt()
    } else {
        a += a;
        let y1 = from_high(hb);
        let y2 = b - y1;
        let t1 = from_high(ha.wrapping_add(0x0010_0000));
        let t2 = a - t1;
        (t1 * y1 - (w * (-w) - (t1 * y2 + t2 * b))).sqrt()
    };
    if k == 0 {
        w
    } else {
        with_high(1.0, high(1.0).wrapping_add(k << 20)) * w
    }
}

const PI_LO: f64 = f64::from_bits(0x3ca1_a626_3314_5c07);

/// `e_atan2.c` của fdlibm 5.3. Bản libm khác ở ngưỡng tỉ số rất lớn.
fn java_atan2(y: f64, x: f64) -> f64 {
    if x.is_nan() || y.is_nan() {
        return x + y;
    }
    if x == 1.0 {
        return libm::atan(y);
    }
    let (hx, hy) = (high(x), high(y));
    let (ix, iy) = (hx & 0x7fff_ffff, hy & 0x7fff_ffff);
    // Bit 0 là dấu của y, bit 1 là dấu của x
    let m = ((hy >> 31) & 1) | ((hx >> 30) & 2);
    if y == 0.0 {
        return match m {
            0 | 1 => y,
            2 => PI,
            _ => -PI,
        };
    }
    let right_angle = if hy < 0 { -FRAC_PI_2 } else { FRAC_PI_2 };
    if x == 0.0 {
        return right_angle;
    }
    if ix == 0x7ff0_0000 {
        return if iy == 0x7ff0_0000 {
            match m {
                0 => FRAC_PI_4,
                1 => -FRAC_PI_4,
                2 => 3.0 * FRAC_PI_4,
                _ => -3.0 * FRAC_PI_4,
            }
        } else {
            match m {
                0 => 0.0,
                1 => -0.0,
                2 => PI,
                _ => -PI,
            }
        };
    }
    if iy == 0x7ff0_0000 {
        return right_angle;
    }
    let k = (iy - ix) >> 20;
    let z = if k > 60 {
        FRAC_PI_2 + 0.5 * PI_LO
    } else if hx < 0 && k < -60 {
        0.0
    } else {
        libm::atan((y / x).abs())
    };
    match m {
        0 => z,
        1 => -z,
        2 => PI - (z - PI_LO),
        _ => (z - PI_LO) - PI,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Ví dụ trong mô tả hàm ở mathExpressions.scala
    #[test]
    fn vi_du_cua_spark() {
        assert_eq!(libm::acos(1.0), 0.0);
        assert!(libm::acos(2.0).is_nan());
        assert_eq!(libm::asin(0.0), 0.0);
        assert!(libm::asin(2.0).is_nan());
        assert_eq!(libm::atan(0.0), 0.0);
        assert_eq!(libm::exp(0.0), 1.0);
        assert_eq!(libm::expm1(0.0), 0.0);
        assert_eq!(java_log1p(0.0), 0.0);
        assert_eq!(java_cosh(0.0), 1.0);
        assert_eq!(java_sinh(0.0), 0.0);
        assert_eq!(spark_asinh(0.0), 0.0);
        assert_eq!(spark_acosh(1.0), 0.0);
        assert!(spark_acosh(0.0).is_nan());
        assert_eq!(spark_atanh(0.0), 0.0);
        assert!(spark_atanh(2.0).is_nan());
        assert_eq!(java_pow(2.0, 3.0), 8.0);
        assert_eq!(java_hypot(3.0, 4.0), 5.0);
        assert_eq!(spark_atan2(0.0, 0.0), 0.0);
        assert_eq!(spark_logarithm(10.0, 100.0), Some(2.0));
    }

    // Trường hợp đặc biệt theo Javadoc của Math.pow
    #[test]
    fn luy_thua_dac_biet_nhu_java() {
        assert!(java_pow(1.0, f64::NAN).is_nan());
        assert!(java_pow(-1.0, f64::INFINITY).is_nan());
        assert!(java_pow(1.0, f64::NEG_INFINITY).is_nan());
        assert_eq!(java_pow(f64::NAN, -0.0), 1.0);
        assert_eq!(java_pow(-0.0, -1.0), f64::NEG_INFINITY);
        assert_eq!(java_pow(-2.0, 3.0), -8.0);
    }

    // Dấu của số 0 và vô cực theo Javadoc của Math
    #[test]
    fn so_khong_va_vo_cuc() {
        assert_eq!(java_sinh(-0.0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(java_log1p(-0.0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(java_log1p(-1.0), f64::NEG_INFINITY);
        assert!(java_log1p(-2.0).is_nan());
        assert_eq!(java_cosh(1000.0), f64::INFINITY);
        assert_eq!(java_sinh(-1000.0), f64::NEG_INFINITY);
        assert_eq!(java_hypot(f64::NAN, f64::INFINITY), f64::INFINITY);
        assert_eq!(java_atan2(f64::INFINITY, f64::INFINITY), FRAC_PI_4);
        assert_eq!(java_atan2(1.0, f64::NEG_INFINITY), PI);
        assert_eq!(spark_atan2(-0.0, -1.0), PI);
        assert_eq!(spark_logarithm(0.0, 1.0), None);
    }
}
