import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stdout

_SCRIPTS = Path(__file__).parents[1]


def _load(name, file):
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / file)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


diff = _load("oracle_load_diff", "oracle-load-diff.py")
prof = _load("oracle_load_profile", "oracle_load_profile.py")

RANGE = "SELECT STATEMENT;TABLE ACCESS BY INDEX ROWID BATCHED DSE_IT_#_MFG.WORK_ORDER;INDEX RANGE SCAN DSE_IT_#_MFG.PK_WORK_ORDER"
FULL = "SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.WORK_ORDER"
FFS = "SELECT STATEMENT;INDEX FAST FULL SCAN DSE_IT_#_MFG.PK_WORK_ORDER"


def stmt(execs=10, gets=100, cpu=1000, rows=10, plans=(RANGE,), fms=1, loads=1):
    return {
        "executions": execs,
        "buffer_gets": gets,
        "cpu_time_us": cpu,
        "rows_processed": rows,
        "loads": loads,
        "parse_calls": execs,
        "plans": list(plans),
        "max_sql_ids_per_fms": fms,
        "sample_text": "SELECT 1",
    }


def flags(base, new, **opts):
    rows = diff.compare_statements({"k": base} if base else {}, {"k": new}, opts)
    return [r for r in rows if r["key"] == "k"][0]["flags"]


class DiffRules(unittest.TestCase):
    def test_identical_profiles_raise_nothing(self):
        self.assertEqual(flags(stmt(), stmt()), [])

    def test_buffer_gets_flag_needs_ratio_and_floor(self):
        # 10 -> 100 gets/exec: 10x and +90 >= floor 50.
        self.assertIn("GETS", flags(stmt(gets=100), stmt(gets=1000)))
        # 2 -> 30 gets/exec: 15x but only +28 (below the floor).
        self.assertNotIn("GETS", flags(stmt(gets=20), stmt(gets=300)))
        # 100 -> 190 gets/exec: +90 but under 2x.
        self.assertNotIn("GETS", flags(stmt(gets=1000), stmt(gets=1900)))
        # Same totals spread over more executions are cheaper, not a regression.
        self.assertEqual(flags(stmt(execs=10, gets=1000), stmt(execs=100, gets=5000)), [])

    def test_cpu_flag_is_wide(self):
        # 1 ms -> 2.5 ms/exec: 2.5x, under the 3x tolerance.
        self.assertNotIn("CPU", flags(stmt(cpu=10000), stmt(cpu=25000)))
        # 1 ms -> 31 ms/exec: 31x and +30 ms >= floor.
        self.assertIn("CPU", flags(stmt(cpu=10000), stmt(cpu=310000)))
        # 1.4 ms -> 9.2 ms/exec (measured noise of the same code): below the 10 ms floor.
        self.assertNotIn("CPU", flags(stmt(cpu=13710), stmt(cpu=92430)))
        # Fewer than 5 executions: CPU is not judged at all.
        self.assertNotIn("CPU", flags(stmt(execs=3, cpu=3000), stmt(execs=3, cpu=300000)))

    def test_gets_rise_with_more_hard_parses_is_noted_not_flagged(self):
        # Measured: SELECT 1 FROM ALL_TABLES WHERE ROWNUM = 0, 2 execs, 7 -> 17 loads.
        base, new = stmt(execs=2, gets=58, loads=7), stmt(execs=2, gets=228, loads=17)
        rows = diff.compare_statements({"k": base}, {"k": new}, None)
        self.assertEqual(rows[0]["flags"], [])
        self.assertEqual(rows[0]["notes"], ["gets rose with hard parses"])
        self.assertIn("GETS", flags(stmt(execs=2, gets=58, loads=7), stmt(execs=2, gets=228, loads=7)))

    def test_too_few_executions_are_not_judged(self):
        self.assertEqual(flags(stmt(execs=1, gets=10), stmt(execs=1, gets=10000)), [])
        self.assertIn("GETS", flags(stmt(execs=1, gets=10), stmt(execs=1, gets=10000), min_execs=1))

    def test_plan_change_to_full_scan(self):
        self.assertIn("FULLSCAN", flags(stmt(), stmt(plans=(FULL,))))
        self.assertIn("FULLSCAN", flags(stmt(), stmt(plans=(FFS,))))
        # Already a full scan in the base: no regression.
        self.assertNotIn("FULLSCAN", flags(stmt(plans=(FULL,)), stmt(plans=(FULL,))))
        # Base without index access (a full scan of another table) is not "was a range scan".
        other = "SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.LOT_HIST"
        self.assertNotIn("FULLSCAN", flags(stmt(plans=(other,)), stmt(plans=(FULL,))))
        # Dictionary plans are judged by their gets, not their scans of SYS tables.
        dict_range = "SELECT STATEMENT;INDEX RANGE SCAN SYS.I_OBJ1"
        dict_full = "SELECT STATEMENT;TABLE ACCESS FULL SYS.OBJ$"
        self.assertNotIn("FULLSCAN", flags(stmt(plans=(dict_range,)), stmt(plans=(dict_full,))))
        # PL/SQL blocks have no plan.
        self.assertEqual(diff.plan_regressions([], [FULL]), [])

    def test_new_statement_and_literal_variation(self):
        self.assertEqual(flags(None, stmt()), ["NEW"])
        self.assertEqual(flags(None, stmt(fms=3)), ["NEW", "LITERAL"])
        self.assertIn("LITERAL", flags(stmt(fms=1), stmt(fms=2)))
        self.assertNotIn("LITERAL", flags(stmt(fms=2), stmt(fms=2)))

    def test_gone_statements_are_reported_not_flagged(self):
        rows = diff.compare_statements({"old": stmt()}, {}, None)
        self.assertEqual(rows[0]["status"], "gone")
        self.assertEqual(rows[0]["flags"], [])

    def test_baseline_with_chunks_and_exit_codes(self):
        base = {"version": 1, "chunks": {"oracle-dq": {"chunk": "oracle-dq", "statements": {"k": stmt()}}}}
        same = {"version": 1, "chunk": "oracle-dq", "statements": {"k": stmt()}}
        worse = {"version": 1, "chunk": "oracle-dq", "statements": {"k": stmt(gets=5000)}}
        with tempfile.TemporaryDirectory() as d:
            paths = {}
            for name, obj in (("base", base), ("same", same), ("worse", worse)):
                paths[name] = Path(d) / f"{name}.json"
                paths[name].write_text(json.dumps(obj))
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(diff.main([str(paths["base"]), str(paths["same"])]), 0)
                self.assertEqual(diff.main([str(paths["base"]), str(paths["worse"])]), 1)
                self.assertEqual(diff.main([str(paths["base"]), str(paths["worse"]), "--chunk", "nope"]), 2)
            self.assertIn("| GETS |", out.getvalue())
        with self.assertRaises(ValueError):
            diff.chunks_of({"x": 1})


class ProfileBuilder(unittest.TestCase):
    CSV = "\n".join(
        [
            '"SQL_ID","CHILD_NUMBER","FMS","PHV","SCHEMA_NAME","MODULE","ACTION","EXECUTIONS","PARSE_CALLS","LOADS","INVALIDATIONS","BUFFER_GETS","DISK_READS","CPU_TIME","ELAPSED_TIME","ROWS_PROCESSED","COMMAND_TYPE","PLAN_OPS","SQL_TEXT"',
            '"a1",0,"111",9,"DSE_IT_AB12CD_RD","dse","full",4,4,1,0,40,0,400,500,8,3,"SELECT STATEMENT;INDEX RANGE SCAN DSE_IT_AB12CD_MFG.PK","SELECT *  FROM ""DSE_IT_AB12CD_MFG"".""T_C1D10806"" WHERE ID = :1"',
            '"b2",0,"222",9,"DSE_IT_ZZ99YY_RD","oracle_it-cb96679173b80a37@host (TNS V1-V3)","-",6,6,1,0,60,0,600,700,12,3,"SELECT STATEMENT;INDEX RANGE SCAN DSE_IT_ZZ99YY_MFG.PK","SELECT * FROM ""DSE_IT_ZZ99YY_MFG"".""T_8DCD0249"" WHERE ID = :1"',
            '"c3",0,"333",0,"DSE_IT_AB12CD_RD","dse","dq",2,2,1,0,0,0,10,10,0,3,"","SELECT /* dse:dq_count */ COUNT(*) FROM X WHERE A = 1"',
            '"c4",0,"333",0,"DSE_IT_AB12CD_RD","dse","dq",2,2,1,0,0,0,10,10,0,3,"","SELECT /* dse:dq_count */ COUNT(*) FROM X WHERE A = 2"',
            '"d5",0,"0",0,"DSE_IT_AB12CD_RD","-","-",1,1,1,0,7,0,1,1,1,3,"","SELECT /* OPT_DYN_SAMP */ /*+ ALL_ROWS */ 1 FROM T SAMPLE (12.5)"',
        ]
    )

    def test_random_namespaces_fold_into_one_key(self):
        p = prof.build_profile(prof.read_rows("noise line\n" + self.CSV), chunk="c", schemas="A,B", max_rows=5)
        st = p["statements"]
        self.assertEqual(len(st), 2, st.keys())
        k = [k for k in st if k.startswith("sql:")][0]
        s = st[k]
        self.assertEqual((s["executions"], s["buffer_gets"], s["sql_id_count"]), (10, 100, 2))
        self.assertEqual(s["plans"], ["SELECT STATEMENT;INDEX RANGE SCAN DSE_IT_#_MFG.PK"])
        self.assertEqual(s["modules"], ["dse", "other"])
        self.assertIn('"DSE_IT_#_MFG"."T_#"', s["sample_text"])
        tagged = st["dse:dq_count"]
        self.assertEqual(tagged["max_sql_ids_per_fms"], 2)
        self.assertEqual(p["recursive_rows_skipped"], 1)
        self.assertTrue(p["truncated"])
        self.assertEqual(p["schemas"], ["A", "B"])

    def test_normalization_keeps_dictionary_names(self):
        for name in ("I_COLTYPE2", "I_OBJ#", "PK_WORK_ORDER", "N_INT18", "SYS.I_HH_OBJ#_INTCOL#"):
            self.assertEqual(prof.normalize_text(name), name)
        self.assertEqual(prof.normalize_text('PARTITION ("SYS_P1234")'), 'PARTITION ("SYS_P#")')
        self.assertEqual(
            prof.normalize_text("SELECT num_rows AS dse_it_ab12cd_rd_1798283829123_plain FROM ALL_TABLES"),
            "SELECT num_rows AS dse_it_#_rd_#_plain FROM ALL_TABLES",
        )
        self.assertEqual(prof.statement_key("SELECT  1\n FROM dual"), prof.statement_key("SELECT 1 FROM dual"))

    def test_snapshot_delta_counts_only_the_step(self):
        hdr = "SQL_ID,CHILD_NUMBER,CHILD_ADDRESS,EXECUTIONS,PARSE_CALLS,LOADS,BUFFER_GETS,CPU_TIME,SQL_TEXT"
        before = prof.read_rows('"SQL_ID"' + hdr[6:] + "\n" + "\n".join([
            "s1,0,A1,10,10,1,100,1000,SELECT 1 FROM DUAL",
            "s2,0,A2,5,5,1,50,500,SELECT 2 FROM DUAL",
            "s3,0,A3,9,9,1,90,900,SELECT 3 FROM DUAL",
        ]))
        after = prof.read_rows('"SQL_ID"' + hdr[6:] + "\n" + "\n".join([
            "s1,0,A1,13,13,1,130,1300,SELECT 1 FROM DUAL",  # shared cursor: +3
            "s2,0,A2,5,5,1,50,500,SELECT 2 FROM DUAL",  # idle: dropped
            "s3,0,A3,2,2,1,20,200,SELECT 3 FROM DUAL",  # reloaded: counts from zero
            "s4,0,A4,1,1,1,7,70,SELECT 4 FROM DUAL",  # new
        ]))
        d = {r["SQL_ID"]: r for r in prof.subtract_snapshot(before, after)}
        self.assertEqual(sorted(d), ["s1", "s3", "s4"])
        self.assertEqual((d["s1"]["EXECUTIONS"], d["s1"]["BUFFER_GETS"], d["s1"]["LOADS"]), ("3", "30", "0"))
        self.assertEqual(d["s3"]["EXECUTIONS"], "2")

    def test_samples_keep_cursors_that_left_the_shared_pool(self):
        hdr = '"SQL_ID","CHILD_NUMBER","CHILD_ADDRESS","EXECUTIONS","PARSE_CALLS"\n'
        s1 = prof.read_rows(hdr + "a,0,A,3,3\nb,0,B,1,1")
        s2 = prof.read_rows(hdr + "a,0,A,7,7")  # b was freed after its table was dropped
        merged = {r["SQL_ID"]: r["EXECUTIONS"] for r in prof.merge_samples([s1, s2])}
        self.assertEqual(merged, {"a": "7", "b": "1"})

    def test_empty_output_and_merge(self):
        self.assertEqual(prof.read_rows(""), [])
        with self.assertRaises(ValueError):
            prof.read_rows("ORA-00942: table or view does not exist")
        a = {"chunk": "x", "schemas": ["A"], "statements": {"k": {**stmt(execs=2, gets=20), "children": 1, "sql_id_count": 1, "modules": ["dse"]}}}
        b = {"chunk": "x", "schemas": ["B"], "statements": {"k": {**stmt(execs=3, gets=30, plans=(FULL,)), "children": 1, "sql_id_count": 1, "modules": ["dse"]}}}
        c = prof.combine_profiles([a, b], "x")
        k = c["statements"]["k"]
        self.assertEqual((k["executions"], k["buffer_gets"], k["sql_id_count"]), (5, 50, 2))
        self.assertEqual(k["plans"], sorted([RANGE, FULL]))
        self.assertEqual(c["schemas"], ["A", "B"])
        self.assertEqual(a["statements"]["k"]["executions"], 2, "inputs are not mutated")
        merged = prof.merge_profiles([{"chunk": "b", "statements": {}}, {"chunk": "a", "statements": {}}])
        self.assertEqual(list(merged["chunks"]), ["a", "b"])


if __name__ == "__main__":
    unittest.main()
