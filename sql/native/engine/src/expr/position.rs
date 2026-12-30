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

//! Hàm theo vị trí dòng: số tăng dần, số partition, số ngẫu nhiên và uuid.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    ArrayRef, AsArray, BinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch,
};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};

use super::{ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::expression::Kind;
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;

/// Cột cuối batch, có giá trị của `monotonically_increasing_id` cho từng dòng.
const POSITION_COLUMN: &str = "__spark_position";
/// Partition nằm trên 33 bit số thứ tự, như MonotonicallyIncreasingID.
const PARTITION_SHIFT: u32 = 33;
const INDEX_MASK: i64 = (1 << PARTITION_SHIFT) - 1;
/// Các số hiệu hàm trong engine.proto cần cột vị trí.
const FUNCTIONS: std::ops::RangeInclusive<i32> = 650..=699;

/// Biểu thức có hàm theo vị trí ở bất kỳ tầng nào hay không.
pub(crate) fn uses_position(expr: &proto::Expression) -> bool {
    let Some(kind) = &expr.kind else {
        return false;
    };
    match kind {
        // JVM chỉ gửi hàm bậc cao khi mọi phần của nó tất định
        Kind::Column(_) | Kind::Literal(_) | Kind::HigherOrder(_) => false,
        Kind::BufferResult(_) | Kind::HllEstimate(_) => false,
        Kind::HostCall(e) => e.args.iter().any(uses_position),
        Kind::ScalarFunction(e) => {
            FUNCTIONS.contains(&e.function) || e.args.iter().any(uses_position)
        }
        Kind::BinaryArithmetic(e) => {
            e.left.as_deref().is_some_and(uses_position)
                || e.right.as_deref().is_some_and(uses_position)
        }
        Kind::Comparison(e) => {
            e.left.as_deref().is_some_and(uses_position)
                || e.right.as_deref().is_some_and(uses_position)
        }
        Kind::Logical(e) => {
            e.left.as_deref().is_some_and(uses_position)
                || e.right.as_deref().is_some_and(uses_position)
        }
        Kind::UnaryArithmetic(e) => e.child.as_deref().is_some_and(uses_position),
        Kind::UnaryPredicate(e) => e.child.as_deref().is_some_and(uses_position),
        Kind::Cast(e) => e.child.as_deref().is_some_and(uses_position),
        Kind::In(e) => e.value.as_deref().is_some_and(uses_position),
        Kind::Coalesce(e) => e.children.iter().any(uses_position),
        Kind::CaseWhen(e) => {
            e.otherwise.as_deref().is_some_and(uses_position)
                || e.branches.iter().any(|branch| {
                    branch.condition.as_ref().is_some_and(uses_position)
                        || branch.value.as_ref().is_some_and(uses_position)
                })
        }
    }
}

/// Cấp cột vị trí cho các batch của một partition, theo đúng thứ tự đọc.
#[derive(Debug)]
pub(crate) struct Positions {
    first: i64,
    next: AtomicI64,
    schema: SchemaRef,
}

impl Positions {
    /// `input` là schema của toán tử con.
    pub(crate) fn new(partition: i64, input: &SchemaRef) -> Self {
        // Java dịch bit kiểu long nên phần tràn bị bỏ.
        let first = partition.wrapping_shl(PARTITION_SHIFT);
        let mut fields = input.fields().to_vec();
        fields.push(Arc::new(Field::new(
            POSITION_COLUMN,
            DataType::Int64,
            false,
        )));
        Self {
            first,
            next: AtomicI64::new(first),
            schema: Arc::new(Schema::new(fields)),
        }
    }

    /// Schema mà biểu thức của Project được dựng trên đó.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Bộ đếm mới bắt đầu lại từ dòng đầu, cho một lần execute.
    pub(crate) fn restart(&self) -> Self {
        Self {
            first: self.first,
            next: AtomicI64::new(self.first),
            schema: Arc::clone(&self.schema),
        }
    }

    /// Trả lại các vị trí vừa cấp, vì batch sẽ được cắt nhỏ rồi tính lại.
    pub(crate) fn rewind(&self, rows: usize) {
        self.next.fetch_sub(rows as i64, Ordering::Relaxed);
    }

    pub(crate) fn attach(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let rows = batch.num_rows() as i64;
        let start = self.next.fetch_add(rows, Ordering::Relaxed);
        let positions = Int64Array::from_iter_values((0..rows).map(|i| start.wrapping_add(i)));
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(positions));
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

#[derive(Debug, Clone, Copy)]
enum Draw {
    Rand,
    Randn,
    /// Giá trị nhỏ nhất và số giá trị, 0 nghĩa là 2^64.
    Uniform {
        lower: i64,
        range: u64,
    },
    Uuid,
}

#[derive(Debug)]
enum PositionKind {
    Id,
    PartitionId,
    Random {
        draw: Draw,
        seed: i64,
        /// Giữ bộ sinh giữa các batch để khỏi sinh lại từ đầu.
        state: Mutex<Option<Generator>>,
    },
}

#[derive(Debug)]
struct PositionExpr {
    kind: PositionKind,
    column: usize,
    data_type: DataType,
}

/// `seed` và `constants` lấy từ lời gọi hàm, `input` phải kết thúc bằng cột vị trí.
pub(super) fn compile(
    function: Function,
    data_type: DataType,
    seed: i64,
    constants: &[Option<proto::Literal>],
    input: &SchemaRef,
) -> Result<ExprRef> {
    let column = match input.fields().last() {
        Some(field) if field.name() == POSITION_COLUMN => input.fields().len() - 1,
        _ => {
            return Err(EngineError::internal(format!(
                "hàm {function:?} chỉ chạy được trong Project"
            )))
        }
    };
    let random = |draw| PositionKind::Random {
        draw,
        seed,
        state: Mutex::new(None),
    };
    let (kind, result) = match (function, constants) {
        (Function::MonotonicallyIncreasingId, []) => (PositionKind::Id, DataType::Int64),
        (Function::SparkPartitionId, []) => (PositionKind::PartitionId, DataType::Int32),
        (Function::Rand, []) => (random(Draw::Rand), DataType::Float64),
        (Function::Randn, []) => (random(Draw::Randn), DataType::Float64),
        (Function::UniformIntegral, [Some(a), Some(b)]) => {
            let (Some(Value::Integral(a)), Some(Value::Integral(b))) = (&a.value, &b.value) else {
                return Err(EngineError::internal("cận của uniform phải là số nguyên"));
            };
            let (lower, upper) = (*a.min(b), *a.max(b));
            let range = (upper.wrapping_sub(lower) as u64).wrapping_add(1);
            (random(Draw::Uniform { lower, range }), DataType::Int64)
        }
        (Function::Uuid, []) => (random(Draw::Uuid), DataType::Binary),
        _ => {
            return Err(EngineError::internal(format!(
                "không hỗ trợ hàm {function:?} với {} đối số",
                constants.len()
            )))
        }
    };
    if data_type != result {
        return Err(EngineError::internal(format!(
            "hàm {function:?} trả {result} nhưng kế hoạch ghi {data_type}"
        )));
    }
    Ok(Arc::new(PositionExpr {
        kind,
        column,
        data_type,
    }))
}

impl SparkExpr for PositionExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let positions = batch
            .columns()
            .get(self.column)
            .and_then(|column| column.as_primitive_opt::<Int64Type>())
            .ok_or_else(|| EngineError::internal("batch thiếu cột vị trí"))?;
        match &self.kind {
            PositionKind::Id => Ok(Arc::new(positions.clone())),
            PositionKind::PartitionId => {
                let ids: Int32Array = positions.unary(|p| (p >> PARTITION_SHIFT) as i32);
                Ok(Arc::new(ids))
            }
            PositionKind::Random { draw, seed, state } => {
                let mut state = state
                    .lock()
                    .map_err(|_| EngineError::internal("khoá của bộ sinh bị hỏng"))?;
                let positions = positions.values();
                Ok(match *draw {
                    Draw::Rand => {
                        let values =
                            generate(&mut state, *seed, positions, |g| g.xor.next_double());
                        Arc::new(Float64Array::from(values))
                    }
                    Draw::Randn => {
                        let values =
                            generate(&mut state, *seed, positions, |g| g.xor.next_gaussian());
                        Arc::new(Float64Array::from(values))
                    }
                    Draw::Uniform { lower, range } => {
                        let values = generate(&mut state, *seed, positions, |g| {
                            lower.wrapping_add(g.offset(range))
                        });
                        Arc::new(Int64Array::from(values))
                    }
                    Draw::Uuid => {
                        let values = generate(&mut state, *seed, positions, Generator::uuid);
                        Arc::new(BinaryArray::from_iter_values(values))
                    }
                })
            }
        }
    }
}

/// Trạng thái của mọi loại bộ sinh tại một dòng của partition.
#[derive(Debug)]
struct Generator {
    partition: i64,
    /// Số thứ tự của dòng mà lần sinh kế tiếp thuộc về.
    next: i64,
    xor: XorShift,
    words: SplitMix,
    twister: Twister,
}

impl Generator {
    /// Spark khởi tạo mỗi bộ sinh bằng `seed + partitionIndex`.
    fn new(seed: i64, partition: i64) -> Self {
        let seed = seed.wrapping_add(partition);
        Self {
            partition,
            next: 0,
            xor: XorShift::new(seed),
            words: SplitMix(seed as u64),
            twister: Twister::new(seed),
        }
    }

    /// Như `UniformIntegralDraw.drawOffset`.
    fn offset(&mut self, range: u64) -> i64 {
        if range != 0 && range <= 1 << 32 {
            return (range as f64 * self.xor.next_double()) as i64;
        }
        let mut word = self.words.next_long();
        if range == 0 {
            return word as i64;
        }
        let reject_below = range.wrapping_neg() % range;
        while word.wrapping_mul(range) < reject_below {
            word = self.words.next_long();
        }
        ((u128::from(word) * u128::from(range)) >> 64) as i64
    }

    /// UUID phiên bản 4 viết thường, như RandomUUIDGenerator.
    fn uuid(&mut self) -> [u8; 36] {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let high = (self.twister.next_long() & 0xFFFF_FFFF_FFFF_0FFF) | 0x4000;
        let low = (self.twister.next_long() | 0x8000_0000_0000_0000) & 0xBFFF_FFFF_FFFF_FFFF;
        let mut bits = (u128::from(high) << 64) | u128::from(low);
        let mut text = [b'-'; 36];
        for (i, slot) in text.iter_mut().enumerate().rev() {
            if !matches!(i, 8 | 13 | 18 | 23) {
                *slot = DIGITS[(bits & 0xF) as usize];
                bits >>= 4;
            }
        }
        text
    }
}

/// Sinh giá trị cho từng vị trí. Vị trí lùi lại thì sinh lại từ đầu partition.
fn generate<T>(
    state: &mut Option<Generator>,
    seed: i64,
    positions: &[i64],
    mut draw: impl FnMut(&mut Generator) -> T,
) -> Vec<T> {
    positions
        .iter()
        .map(|&position| {
            let (partition, index) = (position >> PARTITION_SHIFT, position & INDEX_MASK);
            let mut generator = match state.take() {
                Some(g) if g.partition == partition && g.next <= index => g,
                _ => Generator::new(seed, partition),
            };
            while generator.next < index {
                draw(&mut generator);
                generator.next += 1;
            }
            generator.next += 1;
            let value = draw(&mut generator);
            *state = Some(generator);
            value
        })
        .collect()
}

/// `XORShiftRandom` của Spark cùng các phép của `java.util.Random`.
#[derive(Debug)]
pub(crate) struct XorShift {
    seed: u64,
    gaussian: Option<f64>,
}

impl XorShift {
    pub(crate) fn new(seed: i64) -> Self {
        let bytes = seed.to_be_bytes();
        let low = murmur3(&bytes, 0x3c07_4a61);
        let high = murmur3(&bytes, low);
        Self {
            seed: (u64::from(high) << 32) | u64::from(low),
            gaussian: None,
        }
    }

    /// `bits` nhỏ hơn 32.
    fn next(&mut self, bits: u32) -> u64 {
        let mut next = self.seed ^ (self.seed << 21);
        next ^= next >> 35;
        next ^= next << 4;
        self.seed = next;
        next & ((1 << bits) - 1)
    }

    pub(crate) fn next_double(&mut self) -> f64 {
        let high = self.next(26);
        let low = self.next(27);
        ((high << 27) + low) as f64 * (1.0 / (1u64 << 53) as f64)
    }

    /// Phương pháp cực của `Random.nextGaussian`, dùng StrictMath nên giống từng bit.
    fn next_gaussian(&mut self) -> f64 {
        if let Some(value) = self.gaussian.take() {
            return value;
        }
        loop {
            let v1 = 2.0 * self.next_double() - 1.0;
            let v2 = 2.0 * self.next_double() - 1.0;
            let s = v1 * v1 + v2 * v2;
            if s < 1.0 && s != 0.0 {
                let multiplier = (-2.0 * java_log(s) / s).sqrt();
                self.gaussian = Some(v2 * multiplier);
                return v1 * multiplier;
            }
        }
    }
}

/// `scala.util.hashing.MurmurHash3.bytesHash` cho đúng 8 byte.
fn murmur3(bytes: &[u8; 8], seed: u32) -> u32 {
    let value = u64::from_le_bytes(*bytes);
    let mut hash = seed;
    for word in [value as u32, (value >> 32) as u32] {
        let mixed = word
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593);
        hash = (hash ^ mixed)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    // Trộn lần cuối cùng độ dài.
    hash ^= 8;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}

/// `java.util.SplittableRandom` với gamma mặc định.
#[derive(Debug)]
struct SplitMix(u64);

impl SplitMix {
    fn next_long(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

const STATE: usize = 624;

/// `MersenneTwister` của commons-math3.
#[derive(Debug)]
struct Twister {
    words: Box<[u32; STATE]>,
    index: usize,
}

impl Twister {
    fn new(seed: i64) -> Self {
        Self::from_key([(seed as u64 >> 32) as u32, seed as u32].as_slice())
    }

    /// `init_by_array` của MT19937, `key` dài từ 1 tới 624.
    fn from_key(key: &[u32]) -> Self {
        let mut words = Box::new([0u32; STATE]);
        words[0] = 19_650_218;
        for i in 1..STATE {
            let previous = words[i - 1];
            words[i] = 1_812_433_253u32
                .wrapping_mul(previous ^ (previous >> 30))
                .wrapping_add(i as u32);
        }
        let (mut i, mut j) = (1, 0);
        // Lượt đầu trộn khoá, lượt sau trừ đi vị trí.
        for step in 0..2 * STATE - 1 {
            let previous = words[i - 1] ^ (words[i - 1] >> 30);
            words[i] = if step < STATE {
                let value = (words[i] ^ previous.wrapping_mul(1_664_525))
                    .wrapping_add(key[j])
                    .wrapping_add(j as u32);
                j = (j + 1) % key.len();
                value
            } else {
                (words[i] ^ previous.wrapping_mul(1_566_083_941)).wrapping_sub(i as u32)
            };
            i += 1;
            if i >= STATE {
                words[0] = words[STATE - 1];
                i = 1;
            }
        }
        words[0] = 0x8000_0000;
        Self {
            words,
            index: STATE,
        }
    }

    fn next_int(&mut self) -> u32 {
        if self.index >= STATE {
            for k in 0..STATE {
                let y = (self.words[k] & 0x8000_0000) | (self.words[(k + 1) % STATE] & 0x7fff_ffff);
                let odd = if y & 1 == 1 { 0x9908_b0df } else { 0 };
                self.words[k] = self.words[(k + 397) % STATE] ^ (y >> 1) ^ odd;
            }
            self.index = 0;
        }
        let mut y = self.words[self.index];
        self.index += 1;
        y ^= y >> 11;
        y ^= (y << 7) & 0x9d2c_5680;
        y ^= (y << 15) & 0xefc6_0000;
        y ^ (y >> 18)
    }

    fn next_long(&mut self) -> u64 {
        let high = u64::from(self.next_int());
        (high << 32) | u64::from(self.next_int())
    }
}

const TWO54: f64 = 18_014_398_509_481_984.0;
const LN2_HI: f64 = f64::from_bits(0x3fe6_2e42_fee0_0000);
const LN2_LO: f64 = f64::from_bits(0x3dea_39ef_3579_3c76);
const LG: [f64; 7] = [
    f64::from_bits(0x3fe5_5555_5555_5593),
    f64::from_bits(0x3fd9_9999_9997_fa04),
    f64::from_bits(0x3fd2_4924_9422_9359),
    f64::from_bits(0x3fcc_71c5_1d8e_78af),
    f64::from_bits(0x3fc7_4664_96cb_03de),
    f64::from_bits(0x3fc3_9a09_d078_c69f),
    f64::from_bits(0x3fc2_f112_df3e_5244),
];
const IVLN10: f64 = f64::from_bits(0x3fdb_cb7b_1526_e50e);
const LOG10_2HI: f64 = f64::from_bits(0x3fd3_4413_509f_6000);
const LOG10_2LO: f64 = f64::from_bits(0x3d59_fef3_11f1_2b36);

fn high_word(x: f64) -> i32 {
    (x.to_bits() >> 32) as i32
}

fn with_high_word(x: f64, high: i32) -> f64 {
    f64::from_bits((u64::from(high as u32) << 32) | (x.to_bits() & 0xffff_ffff))
}

/// `StrictMath.log`, tức `__ieee754_log` của fdlibm.
pub(crate) fn java_log(mut x: f64) -> f64 {
    let mut hx = high_word(x);
    let mut k = 0i32;
    if hx < 0x0010_0000 {
        if x == 0.0 {
            return f64::NEG_INFINITY;
        }
        if hx < 0 {
            return f64::NAN;
        }
        // Số cực nhỏ được nhân lên trước.
        k -= 54;
        x *= TWO54;
        hx = high_word(x);
    }
    if hx >= 0x7ff0_0000 {
        return x + x;
    }
    k += (hx >> 20) - 1023;
    hx &= 0x000f_ffff;
    let i = (hx + 0x95f64) & 0x10_0000;
    x = with_high_word(x, hx | (i ^ 0x3ff0_0000));
    k += i >> 20;
    let f = x - 1.0;
    let dk = f64::from(k);
    if (0x000f_ffff & (2 + hx)) < 3 {
        if f == 0.0 {
            return if k == 0 {
                0.0
            } else {
                dk * LN2_HI + dk * LN2_LO
            };
        }
        let r = f * f * (0.5 - 0.333_333_333_333_333_3 * f);
        return if k == 0 {
            f - r
        } else {
            dk * LN2_HI - ((r - dk * LN2_LO) - f)
        };
    }
    let s = f / (2.0 + f);
    let z = s * s;
    let w = z * z;
    let t1 = w * (LG[1] + w * (LG[3] + w * LG[5]));
    let t2 = z * (LG[0] + w * (LG[2] + w * (LG[4] + w * LG[6])));
    let r = t2 + t1;
    if ((hx - 0x6147a) | (0x6b851 - hx)) > 0 {
        let hfsq = 0.5 * f * f;
        if k == 0 {
            f - (hfsq - s * (hfsq + r))
        } else {
            dk * LN2_HI - ((hfsq - (s * (hfsq + r) + dk * LN2_LO)) - f)
        }
    } else if k == 0 {
        f - s * (f - r)
    } else {
        dk * LN2_HI - ((s * (f - r) - dk * LN2_LO) - f)
    }
}

/// `StrictMath.log10`, tức `__ieee754_log10` của fdlibm.
pub(crate) fn java_log10(mut x: f64) -> f64 {
    let mut hx = high_word(x);
    let mut k = 0i32;
    if hx < 0x0010_0000 {
        if x == 0.0 {
            return f64::NEG_INFINITY;
        }
        if hx < 0 {
            return f64::NAN;
        }
        k -= 54;
        x *= TWO54;
        hx = high_word(x);
    }
    if hx >= 0x7ff0_0000 {
        return x + x;
    }
    k += (hx >> 20) - 1023;
    let i = i32::from(k < 0);
    hx = (hx & 0x000f_ffff) | ((0x3ff - i) << 20);
    let y = f64::from(k + i);
    x = with_high_word(x, hx);
    let z = y * LOG10_2LO + IVLN10 * java_log(x);
    z + y * LOG10_2HI
}

#[cfg(test)]
mod tests {
    use arrow::array::Array;
    use arrow::datatypes::{Float64Type, Int32Type};

    use super::*;

    fn input_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]))
    }

    fn batch(rows: usize) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![0; rows]));
        RecordBatch::try_new(input_schema(), vec![column]).unwrap()
    }

    fn expr(function: Function, data_type: DataType, seed: i64, positions: &Positions) -> ExprRef {
        compile(function, data_type, seed, &[], positions.schema()).unwrap()
    }

    fn doubles(expr: &ExprRef, batch: &RecordBatch) -> Vec<f64> {
        let result = expr.evaluate(batch).unwrap();
        result.as_primitive::<Float64Type>().values().to_vec()
    }

    #[test]
    fn hang_so_logarit_dung_nhu_fdlibm() {
        // Đối chiếu dạng bit với dạng thập phân ghi trong fdlibm.
        assert_eq!(LN2_HI, 0.693_147_180_369_123_8);
        assert_eq!(LN2_LO, 1.908_214_929_270_587_7e-10);
        assert_eq!(LG[0], 0.666_666_666_666_673_5);
        assert_eq!(LG[6], 0.147_981_986_051_165_86);
        assert_eq!(IVLN10, std::f64::consts::LOG10_E);
        assert_eq!(java_log(2.0), std::f64::consts::LN_2);
        assert_eq!(java_log(10.0), std::f64::consts::LN_10);
        assert_eq!(java_log(1.0), 0.0);
        assert_eq!(java_log10(10.0), 1.0);
        assert_eq!(java_log10(1000.0), 3.0);
    }

    #[test]
    fn rand_va_randn_dung_gia_tri_trong_tai_lieu_spark() {
        let positions = Positions::new(0, &input_schema());
        let input = positions.attach(&batch(1)).unwrap();
        let rand = expr(Function::Rand, DataType::Float64, 0, &positions);
        assert_eq!(doubles(&rand, &input), [0.760_495_375_828_591_5]);
        let randn = expr(Function::Randn, DataType::Float64, 0, &positions);
        assert_eq!(doubles(&randn, &input), [1.603_499_160_927_843_3]);
    }

    #[test]
    fn chia_batch_hay_tinh_lai_van_cho_cung_day_so() {
        let positions = Positions::new(0, &input_schema());
        let whole = positions.attach(&batch(7)).unwrap();
        for function in [Function::Rand, Function::Randn] {
            let all = doubles(&expr(function, DataType::Float64, 42, &positions), &whole);
            let split = expr(function, DataType::Float64, 42, &positions);
            let mut joined = doubles(&split, &whole.slice(0, 3));
            joined.extend(doubles(&split, &whole.slice(3, 4)));
            assert_eq!(joined, all);
            // Tính lại phần đầu rồi một dòng ở giữa như khi tìm dòng lỗi.
            assert_eq!(doubles(&split, &whole.slice(0, 2)), all[..2]);
            assert_eq!(doubles(&split, &whole.slice(5, 1)), all[5..6]);
        }
    }

    #[test]
    fn partition_quyet_dinh_hat_giong_va_so_tang_dan() {
        let positions = Positions::new(3, &input_schema());
        positions.attach(&batch(2)).unwrap();
        let second = positions.attach(&batch(2)).unwrap();
        let ids = expr(
            Function::MonotonicallyIncreasingId,
            DataType::Int64,
            0,
            &positions,
        );
        let result = ids.evaluate(&second).unwrap();
        let expected = [(3i64 << 33) + 2, (3i64 << 33) + 3];
        assert_eq!(result.as_primitive::<Int64Type>().values(), &expected);
        let partition = expr(Function::SparkPartitionId, DataType::Int32, 0, &positions);
        let result = partition.evaluate(&second).unwrap();
        assert_eq!(result.as_primitive::<Int32Type>().values(), &[3, 3]);
        // Seed -3 ở partition 3 cho cùng dãy như seed 0 ở partition 0.
        let rand = expr(Function::Rand, DataType::Float64, -3, &positions);
        let first = positions.restart().attach(&batch(1)).unwrap();
        assert_eq!(doubles(&rand, &first), [0.760_495_375_828_591_5]);
    }

    #[test]
    fn uniform_so_nguyen_lay_trong_doan_dong() {
        let positions = Positions::new(0, &input_schema());
        let input = positions.attach(&batch(1)).unwrap();
        let bound = |v| {
            Some(proto::Literal {
                value: Some(Value::Integral(v)),
            })
        };
        let uniform = |low, high| {
            let constants = [bound(low), bound(high)];
            let expr = compile(
                Function::UniformIntegral,
                DataType::Int64,
                0,
                &constants,
                positions.schema(),
            )
            .unwrap();
            let result = expr.evaluate(&input).unwrap();
            result.as_primitive::<Int64Type>().value(0)
        };
        // 11 giá trị nhân 0.7604953758285915 bỏ phần lẻ là 8.
        assert_eq!(uniform(10, 20), 18);
        assert_eq!(uniform(20, 10), 18);
        // Đoạn đủ 2^64 giá trị lấy nguyên một từ của SplittableRandom(0).
        assert_eq!(
            uniform(i64::MIN, i64::MAX),
            i64::MIN.wrapping_add(0xe220_a839_7b1d_cdafu64 as i64)
        );
    }

    #[test]
    fn mersenne_twister_dung_day_tham_chieu() {
        let mut twister = Twister::from_key(&[0x123, 0x234, 0x345, 0x456]);
        let values: Vec<u32> = (0..5).map(|_| twister.next_int()).collect();
        assert_eq!(
            values,
            [
                1_067_595_299,
                955_945_823,
                477_289_528,
                4_107_218_783,
                4_228_976_476
            ]
        );
    }

    #[test]
    fn uuid_dung_dang_phien_ban_4() {
        let positions = Positions::new(0, &input_schema());
        let input = positions.attach(&batch(3)).unwrap();
        let uuid = expr(Function::Uuid, DataType::Binary, 7, &positions);
        let result = uuid.evaluate(&input).unwrap();
        let values = result.as_binary::<i32>();
        for row in 0..values.len() {
            let text = values.value(row);
            assert_eq!(text.len(), 36);
            assert_eq!([text[8], text[13], text[18], text[23]], *b"----");
            assert_eq!(text[14], b'4');
            assert!(b"89ab".contains(&text[19]));
        }
        assert_ne!(values.value(0), values.value(1));
    }

    #[test]
    fn ngoai_project_thi_tu_choi() {
        let error = compile(Function::Rand, DataType::Float64, 0, &[], &input_schema());
        assert!(error.is_err());
    }
}
