import pathlib

import pyarrow as pa
import pyarrow.ipc as ipc

HERE = pathlib.Path(__file__).parent


def column(values, type_):
    return pa.array(values, type=type_)


table = pa.table({
    "id": column([0, 1, 2], pa.int32()),
    "t32s": column([0, 3661, None], pa.time32("s")),
    "t32ms": column([0, 3661001, None], pa.time32("ms")),
    "t64ns": column([0, 3661000001000, None], pa.time64("ns")),
    "ts_s": column([0, 1700000000, None], pa.timestamp("s")),
    "ts_ms": column([0, 1700000000123, None], pa.timestamp("ms")),
    "ts_ns": column([0, 1700000000123456789, None], pa.timestamp("ns")),
    "tstz_s": column([0, 1700000000, None], pa.timestamp("s", tz="UTC")),
    "tstz_ms": column([0, 1700000000123, None], pa.timestamp("ms", tz="UTC")),
    "tstz_ns": column([0, 1700000000123456789, None], pa.timestamp("ns", tz="UTC")),
    "dur_s": column([0, 90061, None], pa.duration("s")),
    "dur_ms": column([0, 90061001, None], pa.duration("ms")),
    "dur_us": column([0, 90061001002, None], pa.duration("us")),
    "dur_ns": column([0, 90061001002003, None], pa.duration("ns")),
    "mdn": column([(0, 0, 0), (14, 2, 3000), None], pa.month_day_nano_interval()),
    "ree": pa.RunEndEncodedArray.from_arrays([2, 3], pa.array(["run", "end"])),
    "tstz_s_valid": column([0, 1700000000, 1], pa.timestamp("s", tz="UTC")),
    "t64us": column([0, 3661000001, None], pa.time64("us")),
})
with ipc.new_file(HERE / "units.arrow", table.schema) as writer:
    writer.write_table(table)

overflow = pa.table({"id": column([0, 1], pa.int32()),
                     "dur_s": column([0, 9223372036854775], pa.duration("s")),
                     "t32s": column([0, 2147483647], pa.time32("s")),
                     "t32ms": column([0, -1], pa.time32("ms")),
                     "t64ns": column([0, 86400000000001], pa.time64("ns")),
                     "t64us": column([0, 86400000001], pa.time64("us"))})
with ipc.new_file(HERE / "overflow.arrow", overflow.schema) as writer:
    writer.write_table(overflow)
