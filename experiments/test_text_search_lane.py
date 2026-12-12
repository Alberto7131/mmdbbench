"""The text-search lane harness (experiments/text_search_lane): the cells against the design page, the BEIR loader and its manifest, the analyzer specification, our own
relevance function against a hand-computed fixture, reciprocal rank fusion, the seeded query lists against a brute-force oracle, one real engine (the SQLite of the
Python build with FTS5) end to end on a tiny synthetic BEIR-shaped root, the hybrid class with a test-only adapter, `cannot express` for what an adapter has no form
for, the shared passes reused from the table lanes, and the registration against the code.

Offline and fast: no docker, no server, no JVM, no download. DuckDB runs only where the package and its fts extension are available (CI has none;
`text_search_cli.py smoke` covers it).
"""

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import sys
import zipfile

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
TX = os.path.join(HERE, "text_search_lane")
TL = os.path.join(HERE, "table_lanes")
for p_ in (TX, TL, HERE):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import text_search_cells as tc  # noqa: E402
import text_search_cli  # noqa: E402
import text_search_data as data  # noqa: E402
import text_search_engines as te  # noqa: E402
import bounded_class as bc  # noqa: E402
import table_analyze as analyze  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402

DESIGN = open(os.path.join(HERE, "..", "docs", "next-design.md"), encoding="utf-8").read()
PREREG = open(os.path.join(TX, "PREREG-text-search-lane.md"), encoding="utf-8").read()


@pytest.fixture
def lanes():
    """The text lane's settings for one test, then the table lanes' again (the module state is shared with the other lane tests)."""
    old = (core.HARNESS, list(core.LANES), list(core.OLTP_LANES), driver.CLI)
    text_search_cli.setup()
    yield
    core.HARNESS = old[0]
    core.use_lanes(old[1], old[2])
    driver.CLI = old[3]


@pytest.fixture(scope="module")
def study(tmp_path_factory):
    """A tiny synthetic data root, its params, and the SQLite stores of both configurations and both datasets."""
    base = str(tmp_path_factory.mktemp("tx"))
    root, work = os.path.join(base, "data"), os.path.join(base, "work")
    data.write_synthetic(root, "smoke")
    a = argparse.Namespace(
        data_root=root,
        work=work,
        cpus="0",
        mem_gb=1,
        profile="smoke",
        backend="sqlite",
        config="aligned",
        dataset="nq",
        durability="bounded",
    )
    assert text_search_cli.cmd_prepare(a) == 0
    for ds in ("nq", "cohere"):
        for cfg in data.CONFIGS:
            assert text_search_cli.cmd_load(argparse.Namespace(**dict(vars(a), dataset=ds, config=cfg))) == 0
    return a, root, work, json.load(open(os.path.join(work, "params.json")))


def ds_of(study, key):
    a, _, _, params = study
    return text_search_cli.ds_ctx(a, params, key)


def run_cell(study, tmp_path, cls, config="aligned", durability="-", key="nq", eng=None, forms=None, runs_dir=None):
    a, root, work, params = study
    ds = ds_of(study, key)
    cell = {
        "backend": "sqlite",
        "lane": tc.BY_ID[cls]["lane"],
        "scale": data.DATASETS[key]["scale"],
        "workload": tc.workload_name(cls, config),
        "durability_class": durability,
    }
    eng = eng or te.TextSQLite(cpus="0", mem_gb=1, durability=bc.class_of_cell(durability), config=config, dataset=key)
    rows = []
    store = text_search_cli.store_of(work, key, "sqlite", config)
    tc.execute(
        cell,
        eng,
        store,
        str(tmp_path / ("r" + cls + config + durability + key)),
        forms or all_forms(),
        ds,
        "0",
        lambda row, hard: rows.append(row),
        runs_dir,
    )
    assert len(rows) == 1
    return rows[0]


def all_forms():
    return {c: {"form": f, "outcome": "answered", "tried": []} for c, (f,) in te.DEFAULT_FORMS.items()}


# ---------------------------------------------------------------- the cells are the design page's


def test_query_classes_match_the_design_table():
    rows = {
        m.group(2): m.group(1)
        for m in re.finditer(
            r"^\| ([^|]+) \| (T\d\d) \|", DESIGN.split("### 3.7 Text search lane")[1].split("### 3.8")[0], re.M
        )
    }
    assert sorted(rows) == [f"T{i:02d}" for i in range(1, 10)]
    assert set(tc.BY_ID) >= set(rows) and set(data.CLASS_OPS) == {f"T{i:02d}" for i in range(1, 9)}
    for q in (
        "single term",
        "multi-term OR",
        "multi-term AND",
        "phrase",
        "total hit count",
        "filtered",
        "prefix",
        "hybrid",
        "time until searchable",
    ):
        assert any(q in v for v in rows.values()), q
    assert (
        "single term" in tc.BY_ID["T01"]["name"]
        and "hybrid" in tc.BY_ID["T08"]["name"]
        and "searchable" in tc.BY_ID["T09"]["name"]
    )


def test_datasets_match_the_design():
    section = DESIGN.split("### 3.7 Text search lane")[1].split("### 3.8")[0]
    for key in ("nq", "hotpotqa"):
        d = data.DATASETS[key]
        assert d["md5"] in section and f"{d['passages']:,}" in section and f"{d['test_queries']:,}" in section
    assert (
        data.DATASETS["cohere"]["scored"] is False
        and data.DATASETS["nq"]["classes"] == ["T02", "T08"]
        and data.DATASETS["hotpotqa"]["classes"] == ["T02"]
    )
    assert data.DATASETS["cohere"]["classes"] == ["T01", "T03", "T04", "T05", "T06", "T07"]
    for k, d in data.DATASETS.items():
        assert data.BY_SCALE[d["scale"]] == k


def test_configurations_are_the_designs():
    assert data.CONFIGS == ("aligned", "vendor")
    assert "lowercase, Unicode word tokens, no stop words, no stemming" in data.CONFIG_SPEC["aligned"]["analyzer"]
    assert (
        "lowercase, Unicode word tokens, no stop words, no stemming" in DESIGN
        and "k1 1.2 and b 0.75" in data.CONFIG_SPEC["aligned"]["bm25"]
    )
    assert (
        "English stemming and stop words" in data.CONFIG_SPEC["vendor"]["analyzer"]
        and "engine's default" in data.CONFIG_SPEC["vendor"]["bm25"]
    )
    for cls in te.ENGINES.values():
        assert set(cls.ANALYZER) == set(data.CONFIGS) and all(
            {"analyzer", "bm25", "fields", "index"} <= set(v) for v in cls.ANALYZER.values()
        )


def test_cell_list_classes_lanes_and_durability():
    cs = tc.cell_list(["sqlite"], "beir_nq_small")
    ids = [core.cell_id(c) for c in cs]
    assert len(ids) == len(set(ids))
    by = {(tc.split_workload(c["workload"])[0], c["durability_class"]) for c in cs}
    assert {
        ("T02", "-"),
        ("T08", "-"),
        ("bulk-load", "-"),
        ("insert-batch", "bounded"),
        ("T09", "bounded"),
        ("T09", "strict"),
    } <= by
    assert ("insert-batch", "strict") not in by  # the check cell is the smallest write operation only
    assert not any(w == "load-txn" for w, _ in by) and {d for _, d in by} == {"-", "bounded", "strict"}
    assert not any(c["durability_class"] != "-" for c in cs if c["lane"] == tc.LANE_QUERY) and not any(
        w == "T01" for w, _ in by
    )
    assert {c["lane"] for c in cs} == {tc.LANE_QUERY, tc.LANE_LOAD, tc.LANE_WRITE}
    assert {tc.split_workload(c["workload"])[1] for c in cs} == {"aligned", "vendor"}
    cs2 = tc.cell_list(["sqlite"], "cohere_text")
    assert {tc.split_workload(c["workload"])[0] for c in cs2 if c["lane"] == tc.LANE_QUERY} == {
        "T01",
        "T03",
        "T04",
        "T05",
        "T06",
        "T07",
    }
    assert all(tc.is_write(c) == (c["lane"] != tc.LANE_QUERY) for c in cs + cs2)
    assert all(not tc.is_write(c) or c["durability_class"] in ("-", "bounded", "strict") for c in cs)
    assert all((c["durability_class"] == "strict") == tc.is_check_cell(c) for c in cs + cs2)


# ---------------------------------------------------------------- the tokenizer and the loader


def test_tokenizer_is_lowercase_unicode_word_tokens():
    assert data.tokenize("The Quick-brown fox_jumps, CAFÉ naïve 3D 42!") == [
        "the",
        "quick",
        "brown",
        "fox",
        "jumps",
        "café",
        "naïve",
        "3d",
        "42",
    ]
    assert (
        data.dedupe(["a", "b", "a"]) == ["a", "b"]
        and data.flat_text("T", "x") == "T\nx"
        and data.flat_text("", "x") == "x"
    )
    assert data.marker(0) == "zqxaaaaq" and data.marker(65535) == "zqxppppq" and not re.search(r"\d", data.marker(123))


def test_loader_reads_beir_files(study):
    a, root, _, _ = study
    corpus = list(data.iter_corpus(os.path.join(root, "nq", data.CORPUS)))
    assert corpus[0][0] == 0 and corpus[0][1] == "d00000" and len(corpus) == 200
    qs = data.read_queries(os.path.join(root, "nq", data.QUERIES))
    qrels = data.read_qrels(os.path.join(root, "nq", data.QRELS))
    assert (
        len(qs) == 12
        and set(qrels) == {q for q, _ in qs}
        and all(isinstance(v, int) for r in qrels.values() for v in r.values())
    )
    assert not os.path.exists(os.path.join(root, "cohere", data.QUERIES))  # an unscored dataset has a corpus only


def test_manifest_verifies_and_detects_change(study, tmp_path):
    a, root, _, _ = study
    man, probs = data.check_manifest(root)
    assert probs == [] and man["synthetic"] is True and set(man["datasets"]) == {"nq", "cohere"}
    assert (
        man["datasets"]["nq"]["documents"] == 200
        and man["datasets"]["nq"]["judged_queries"] == 12
        and man["datasets"]["nq"]["beir_md5"] == data.DATASETS["nq"]["md5"]
    )
    copy = str(tmp_path / "root")
    shutil.copytree(root, copy)
    with open(os.path.join(copy, "nq", data.CORPUS), "a") as fh:
        fh.write(json.dumps({"_id": "x", "title": "", "text": "extra"}) + "\n")
    assert any("nq/corpus.jsonl" in x for x in data.check_manifest(copy)[1])
    os.remove(os.path.join(copy, "nq", data.QRELS))
    assert any("missing" in x for x in data.check_manifest(copy)[1])


def make_zip(path, files):
    with zipfile.ZipFile(path, "w") as z:
        for name, text in files.items():
            z.writestr(name, text)


def test_unpack_beir_zip_checks_the_md5_and_the_paths(tmp_path, monkeypatch):
    z = str(tmp_path / "nq.zip")
    good = {
        "nq/corpus.jsonl": json.dumps({"_id": "a", "title": "t", "text": "x"}) + "\n",
        "nq/queries.jsonl": json.dumps({"_id": "q", "text": "x"}) + "\n",
        "nq/qrels/test.tsv": "query-id\tcorpus-id\tscore\nq\ta\t1\n",
        "nq/qrels/train.tsv": "no",
    }
    make_zip(z, good)
    with pytest.raises(SystemExit, match="md5"):
        data.unpack_beir_zip(z, str(tmp_path / "out"), "nq")  # not the md5 of the design: nothing is written
    assert not os.path.exists(str(tmp_path / "out" / "nq"))
    md5 = hashlib.md5(open(z, "rb").read()).hexdigest()
    monkeypatch.setitem(data.DATASETS["nq"], "md5", md5)
    info = data.unpack_beir_zip(z, str(tmp_path / "out"), "nq")
    assert info["zip_md5"] == md5 and info["zip_sha256"] == hashlib.sha256(open(z, "rb").read()).hexdigest()
    assert sorted(os.listdir(tmp_path / "out" / "nq")) == ["corpus.jsonl", "qrels", "queries.jsonl"] and os.listdir(
        tmp_path / "out" / "nq" / "qrels"
    ) == ["test.tsv"]
    man = data.write_manifest(str(tmp_path / "out"), ["nq"], extra={"nq": info})
    assert (
        man["datasets"]["nq"]["zip_md5"] == md5
        and man["datasets"]["nq"]["documents"] == 1
        and data.check_manifest(str(tmp_path / "out"))[1] == []
    )
    evil = str(tmp_path / "evil.zip")
    make_zip(evil, {"../corpus.jsonl": "x"})
    monkeypatch.setitem(data.DATASETS["nq"], "md5", hashlib.md5(open(evil, "rb").read()).hexdigest())
    data.unpack_beir_zip(
        evil, str(tmp_path / "out2"), "nq"
    )  # only the base name is used, so the member cannot leave the folder
    assert not os.path.exists(str(tmp_path / "corpus.jsonl")) and os.path.exists(
        str(tmp_path / "out2" / "nq" / "corpus.jsonl")
    )


# ---------------------------------------------------------------- relevance, by our own function, against a hand-computed fixture

QRELS = {"q1": {"a": 3, "b": 2, "c": 1, "d": 0}, "q2": {"x": 1, "y": 1}, "q3": {"m": 1}}
RUN = {"q1": ["b", "z", "a", "c", "w"], "q2": ["y", "p", "q"], "q3": []}


def test_ndcg_and_recall_match_the_hand_computed_fixture():
    # q1: DCG = 2/log2(2) + 0 + 3/log2(4) + 1/log2(5); the ideal order is 3, 2, 1: 3/log2(2) + 2/log2(3) + 1/log2(4)
    q1 = (2 / 1 + 3 / 2 + 1 / math.log2(5)) / (3 / 1 + 2 / math.log2(3) + 1 / 2)
    assert data.ndcg_at_k(RUN["q1"], QRELS["q1"], 10) == pytest.approx(q1) and q1 == pytest.approx(0.8254, abs=1e-4)
    # q2: one of two relevant at rank 1, DCG = 1, ideal = 1 + 1/log2(3)
    q2 = 1 / (1 + 1 / math.log2(3))
    assert data.ndcg_at_k(RUN["q2"], QRELS["q2"], 10) == pytest.approx(q2)
    assert (
        data.recall_at_k(RUN["q1"], QRELS["q1"], 100) == 1.0 and data.recall_at_k(RUN["q2"], QRELS["q2"], 100) == 0.5
    )  # the judgement 0 of d is not relevant
    r = data.evaluate(RUN, QRELS)
    assert (
        r["queries"] == 3
        and r["ndcg_cut_10"] == pytest.approx((q1 + q2 + 0) / 3)
        and r["recall_100"] == pytest.approx((1.0 + 0.5 + 0.0) / 3)
    )


def test_scoring_edge_cases():
    qrel = {"a": 1}
    assert data.ndcg_at_k(["x"] * 9 + ["a"], qrel, 10) == pytest.approx(1 / math.log2(11))  # rank 10 still counts
    assert (
        data.ndcg_at_k(["x"] * 10 + ["a"], qrel, 10) == 0.0 and data.recall_at_k(["x"] * 10 + ["a"], qrel, 100) == 1.0
    )  # rank 11 does not, for nDCG
    assert data.recall_at_k(["x"] * 100 + ["a"], qrel, 100) == 0.0
    assert data.ndcg_at_k(["a", "a", "a"], qrel, 10) == 1.0  # a repeated id counts once
    assert data.ndcg_at_k(["a"], {"a": 0}, 10) == 0.0 and data.recall_at_k(["a"], {"a": 0}, 100) == 0.0
    assert data.evaluate({}, {"q": {"a": 1}}) == {
        "ndcg_cut_10": 0.0,
        "recall_100": 0.0,
        "queries": 1,
    }  # a judged query that the run lacks scores 0
    assert data.ndcg_at_k(["a", "b"], {"a": 2, "b": 2}, 10) == 1.0


def test_trec_run_file(tmp_path):
    p = str(tmp_path / "r.run")
    data.write_trec_run(p, {"q2": ["b", "a"], "q1": ["c"]}, "tag")
    assert open(p).read().splitlines() == ["q1 Q0 c 1 1.000000 tag", "q2 Q0 b 1 2.000000 tag", "q2 Q0 a 2 1.000000 tag"]


def test_reciprocal_rank_fusion_by_hand():
    def s(*ranks):
        return sum(1 / (60 + r) for r in ranks)

    fused = data.rrf([["a", "b", "c"], ["c", "a", "d"]], k=60, top=10)
    assert fused == ["a", "c", "b", "d"] and s(1, 2) > s(3, 1) > s(2) > s(3)
    assert data.rrf([["a", "b"], ["b", "a"]], 60, 10) == ["a", "b"]  # equal scores: the id decides
    assert data.rrf([["a", "b", "c"]], 60, 2) == ["a", "b"] and data.rrf([["a", "a", "b"]], 60, 10) == ["a", "b"]


# ---------------------------------------------------------------- the seeded query lists and the expected sets


def corpus_of(study, key="cohere"):
    return os.path.join(study[1], key, data.CORPUS)


def test_bindings_are_seeded_and_follow_the_rules(study):
    prof = data.PROFILES["smoke"]
    ids, df, piv = data.corpus_stats(corpus_of(study), data.SEED, 4 * prof["per_class"] + 10)
    ids2, df2, piv2 = data.corpus_stats(corpus_of(study), data.SEED, 4 * prof["per_class"] + 10)
    b = data.draw_bindings(ids, df, piv, data.SEED, prof)
    assert b == data.draw_bindings(ids2, df2, piv2, data.SEED, prof) and piv == piv2
    dec, _ = data.term_deciles(df, prof["min_df"])
    assert {x["decile"] for x in b["T01"]} == set(range(1, 11)) and all(
        dec[x["terms"][0]] == x["decile"] for x in b["T01"]
    )
    assert all(len(set(x["terms"])) == 2 and all(4 <= dec[t] <= 9 for t in x["terms"]) for x in b["T03"])
    assert all(len(x["terms"]) == 2 and all(6 <= dec[t] <= 10 for t in x["terms"]) and x["count"] for x in b["T05"])
    assert all(5 <= dec[x["terms"][0]] <= 9 and x["filter"] == {"share_lt": prof["share_lt"]} for x in b["T06"])
    assert all(len(x["terms"][0]) == 3 for x in b["T07"]) and len({x["terms"][0] for x in b["T07"]}) == len(b["T07"])
    assert 0 < len(b["T04"]) <= prof["per_class"] and all(
        x["op"] == "phrase" and len(x["terms"]) == 2 for x in b["T04"]
    )
    other = data.draw_bindings(ids, df, piv, data.SEED + 1, prof)
    assert other["T01"] != b["T01"]


def test_expected_sets_equal_a_brute_force_scan(study):
    prof = data.PROFILES["smoke"]
    path = corpus_of(study)
    ids, df, piv = data.corpus_stats(path, data.SEED, 4 * prof["per_class"] + 10)
    b = data.draw_bindings(ids, df, piv, data.SEED, prof)
    exp = data.expected_sets(path, ids, df, b, data.SEED, prof["sample"])
    docs = [(i, data.tokenize(data.flat_text(t, x))) for _, i, t, x in data.iter_corpus(path)]
    seen = 0
    for cls in ("T01", "T03", "T04", "T05", "T06", "T07"):
        assert len(exp[cls]) == len(b[cls])
        for bind, e in zip(b[cls], exp[cls]):
            t = bind["terms"]
            if bind["op"] == "and":
                want = [i for i, tk in docs if all(x in tk for x in t)]
            elif bind["op"] == "phrase":
                want = [i for i, tk in docs if any(tk[j : j + 2] == t for j in range(len(tk) - 1))]
            elif bind["op"] == "prefix":
                want = [i for i, tk in docs if any(x.startswith(t[0]) for x in tk)]
            elif bind["op"] == "filtered":
                want = [i for i, tk in docs if t[0] in tk and data.share_key(i) < bind["filter"]["share_lt"]]
            else:
                want = [i for i, tk in docs if any(x in tk for x in t)]
            assert sorted(want) == e["ids"] and e["total"] == len(want) and e["sha256"] == data.set_sha(want)
            seen += 1
    assert seen > 30 and all(e["total"] >= 1 for e in exp["T04"])


def test_large_expected_sets_are_stored_as_a_hash(study, monkeypatch):
    monkeypatch.setattr(data, "SET_STORE_MAX", 3)
    path = corpus_of(study)
    prof = data.PROFILES["smoke"]
    ids, df, piv = data.corpus_stats(path, data.SEED, 30)
    b = data.draw_bindings(ids, df, piv, data.SEED, prof)
    e = data.expected_sets(path, ids, df, b, data.SEED, 2)["T01"][-1]
    assert e["ids"] is None and e["total"] > 3 and len(e["sha256"]) == 64


def test_insert_docs_are_seeded_copies_with_one_marker_each(study):
    path = corpus_of(study, "nq")
    docs = data.insert_docs(path, 10)
    assert (
        docs == data.insert_docs(path, 10)
        and len({d["marker"] for d in docs}) == 10
        and all(d["marker"] in data.tokenize(d["text"]) for d in docs)
    )
    assert [d["id"] for d in docs] == [f"ins-{i}" for i in range(10)] and all(
        d["share"] == data.share_key(d["id"]) for d in docs
    )


def test_vector_oracle_is_exact_brute_force():
    m = [[1.0, 0.0], [0.0, 1.0], [0.7, 0.7], [-1.0, 0.0]]
    assert data.cosine_top([1.0, 0.1], m, ["a", "b", "c", "d"], 2) == ["a", "c"]
    np = pytest.importorskip("numpy")
    assert data.cosine_top([1.0, 0.1], np.array(m, dtype="float32"), ["a", "b", "c", "d"], 2) == ["a", "c"]


# ---------------------------------------------------------------- an engine end to end (SQLite FTS5 of the Python build)


@pytest.mark.parametrize("cfg", data.CONFIGS)
def test_load_records_state_and_the_index_step(study, cfg):
    a, root, work, params = study
    for key in ("nq", "cohere"):
        info = json.load(open(os.path.join(text_search_cli.store_of(work, key, "sqlite", cfg), "load.json")))
        assert (
            info["digest_ok"]
            and info["rows"] == {"docs": params["datasets"][key]["documents"]}
            and info["config"] == cfg
        )
        assert (
            info["load_s"] > 0
            and info["index_build_s"] >= 0
            and info["build_s"] == pytest.approx(info["load_s"] + info["index_build_s"])
        )
        assert (
            "ingest_mode" not in info
            and info["ingest_path"] == "executemany in one transaction"
            and info["load_durability"]["synchronous"] == "NORMAL"
        )
        assert info["load_durability"]["requested"].startswith("none (bulk path)")


def test_the_bulk_load_gives_the_oracles_state(study):
    a, root, work, params = study
    want = params["datasets"]["nq"]["digest"]
    assert data.expected_digest(os.path.join(root, "nq", data.CORPUS)) == want
    info = json.load(open(os.path.join(work, "store", "nq", "sqlite.aligned", "load.json")))
    assert info["digest_ok"] and info["digest"] == want["digest"] and info["digest_rows"] == want["rows"]
    assert (
        not hasattr(text_search_cli, "cmd_modes")
        and not hasattr(tc, "qualify_modes")
        and not hasattr(te, "INGEST_MODES")
    )


@pytest.mark.parametrize(
    "cls,key",
    [
        ("T02", "nq"),
        ("T01", "cohere"),
        ("T03", "cohere"),
        ("T04", "cohere"),
        ("T05", "cohere"),
        ("T06", "cohere"),
        ("T07", "cohere"),
    ],
)
@pytest.mark.parametrize("cfg", data.CONFIGS)
def test_sqlite_runs_every_query_class(study, tmp_path, lanes, cls, key, cfg):
    row = run_cell(study, tmp_path, cls, cfg, key=key)
    assert row["outcome"] == "answered" and row["answer_ok"], row.get("answer_note")
    assert (
        row["config"] == cfg
        and row["harness"] == "text_search_lane/1"
        and row["engine_class"] == "in-process"
        and row["settings_ok"]
        and row["durability_class"] == "-"
    )
    assert (
        row["iters"] == 3 * row["bindings"]
        and row["w_reduced"] is False
        and row["metrics"] == {"median_ms": row["median_ms"]}
    )
    assert (
        row["p50_ms"] <= row["p95_ms"] <= row["p99_ms"] <= row["max_ms"]
        and row["result_size_median"] >= 0
        and row["cold_ms"] > 0
    )
    assert row["count_agreement"] == 1.0 or cfg == "vendor"
    if cfg == "aligned":
        assert row["count_agreement"] == 1.0 and row["sets_checked"] > 0
    if cls == "T05":
        assert row["hit_count_median"] > 0


def test_a_scored_class_carries_relevance_and_a_run_file(study, tmp_path, lanes):
    runs = str(tmp_path / "runs")
    row = run_cell(study, tmp_path, "T02", key="nq", runs_dir=runs)
    ds = ds_of(study, "nq")
    qrels = data.read_qrels(os.path.join(ds["dir"], data.QRELS))
    assert (
        row["judged_queries"] == len(qrels) == row["queries_run"]
        and 0 < row["ndcg_cut_10"] <= 1
        and 0 < row["recall_100"] <= 1
    )
    [f] = os.listdir(runs)
    assert f.startswith("sqlite_text_search_query_beir_nq_small_T02.aligned") and row[
        "trec_run_sha256"
    ] == core.sha256_file(os.path.join(runs, f))
    run = {}
    for ln in open(os.path.join(runs, f)):
        q, _, d, r, _, _ = ln.split()
        run.setdefault(q, []).append(d)
    assert data.evaluate(run, qrels)["ndcg_cut_10"] == pytest.approx(
        row["ndcg_cut_10"]
    )  # the run file gives the figure of the row
    assert all(len(v) <= 100 for v in run.values())
    again = run_cell(study, tmp_path / "again", "T02", key="nq", runs_dir=runs)
    assert again["trec_run_sha256"] == row["trec_run_sha256"] and len(os.listdir(runs)) == 1


def test_the_load_cell_is_one_bulk_load_with_the_engine_bounded(study, tmp_path, lanes):
    bulk = run_cell(study, tmp_path, tc.LOAD_BULK)
    assert (
        bulk["outcome"] == "answered"
        and bulk["answer_ok"]
        and bulk["docs"] == 200
        and bulk["metrics"] == {"build_s": bulk["build_s"]}
    )
    assert (
        bulk["load_s"] > 0
        and bulk["index_build_s"] >= 0
        and bulk["build_s"] >= bulk["load_s"] + bulk["index_build_s"] - 1e-6
    )
    assert "ingest_mode" not in bulk and bulk["ingest_path"] == "executemany in one transaction"
    assert "takes no durability class" in bulk["durability_note"] and bulk["load_durability"]["synchronous"] == "NORMAL"
    assert bulk["durability_readback"]["synchronous"] == "NORMAL" and bulk["settings"]["synchronous"] == "NORMAL"
    assert not hasattr(tc, "LOAD_TXN") and "load-txn" not in tc.BY_ID


@pytest.mark.parametrize("cfg", data.CONFIGS)
def test_write_cells_check_the_state(study, tmp_path, lanes, cfg):
    for d in ("bounded", "strict"):
        b = run_cell(study, tmp_path, tc.INSERT_BATCH, cfg, d)
        q = run_cell(study, tmp_path, tc.T09, cfg, d)
        assert b["outcome"] == q["outcome"] == "answered" and b["answer_ok"] and q["answer_ok"], (
            b.get("answer_note"),
            q.get("answer_note"),
        )
        assert (
            b["docs_inserted"] == 40
            and b["ops"] == 3
            and b["warm_ops"] == 1
            and q["docs_inserted"] == 12
            and q["warm_ops"] == 1
            and q["ops"] == 11
        )
        assert set(b["metrics"]) == {"median_ms", "ops_per_s"} and set(q["metrics"]) == {"median_ms"}
        assert b["settings"]["synchronous"] == {"bounded": "NORMAL", "strict": "FULL"}[d]


def test_a_write_cell_does_not_change_the_store(study, tmp_path, lanes):
    a, root, work, params = study
    store = text_search_cli.store_of(work, "nq", "sqlite", "aligned")
    before = core.sha256_file(os.path.join(store, te.TextSQLite.FILE))
    run_cell(study, tmp_path, tc.INSERT_BATCH, "aligned", "bounded")
    assert core.sha256_file(os.path.join(store, te.TextSQLite.FILE)) == before


def test_durability_class_is_read_back_onto_the_row(study, tmp_path, lanes, monkeypatch):
    row = run_cell(study, tmp_path, tc.INSERT_BATCH, "aligned", "bounded")
    assert row["settings"]["synchronous"] == "NORMAL" and row["durability_class"] == "bounded"
    monkeypatch.setattr(te.TextSQLite, "expected_settings", lambda self: {"synchronous": "EXTRA"})
    row = run_cell(study, tmp_path, tc.INSERT_BATCH, "aligned", "bounded")
    assert row["outcome"] == "not run" and "settings read back differ" in row["error"]


def test_a_wrong_answer_is_wrong_not_answered(study, tmp_path, lanes, monkeypatch):
    orig = te.TextSQLite.count_hits
    monkeypatch.setattr(te.TextSQLite, "count_hits", lambda self, b: orig(self, b) + 1)
    row = run_cell(study, tmp_path, "T03", key="cohere")
    assert row["outcome"] == "wrong" and "matching documents" in row["answer_note"] and not row["answer_ok"]
    monkeypatch.setattr(te.TextSQLite, "count_hits", orig)
    monkeypatch.setattr(te.TextSQLite, "match_all", lambda self, b: [])
    row = run_cell(study, tmp_path, "T03", key="cohere")
    assert row["outcome"] == "wrong" and "match set differs" in row["answer_note"]


def test_a_wrong_load_state_is_wrong(study, tmp_path, lanes, monkeypatch):
    orig = te.TextSQLite.prepare_rows
    monkeypatch.setattr(te.TextSQLite, "prepare_rows", lambda self, prep, d: orig(self, prep[:-1], d))
    row = run_cell(study, tmp_path, tc.LOAD_BULK)
    assert row["outcome"] == "wrong" and "differ from the oracle" in row["answer_note"]


def test_the_vendor_idiom_is_judged_on_form_not_on_sets(study, tmp_path, lanes, monkeypatch):
    orig = te.TextSQLite.count_hits
    monkeypatch.setattr(te.TextSQLite, "count_hits", lambda self, b: orig(self, b) + 1)
    row = run_cell(study, tmp_path, "T03", "vendor", key="cohere")
    assert row["outcome"] == "answered" and row["count_agreement"] == 0.0 and row["sets_checked"] == 0


def test_an_engine_error_is_a_result(study, tmp_path, lanes, monkeypatch):
    def boom(self, b):
        raise RuntimeError("engine exploded")

    monkeypatch.setattr(te.TextSQLite, "q_and", boom)
    row = run_cell(study, tmp_path, "T03", key="cohere")
    assert row["outcome"] == "error" and "engine exploded" in row["error"]


# ---------------------------------------------------------------- qualify: forms and outcomes


def classify(eng):
    return lambda e: "syntax" if eng.is_syntax_error(e) else "error"


def qualified(study, tmp_path, cls, key, eng):
    a, _, work, _ = study
    eng.open(text_search_cli.store_of(work, key, "sqlite", eng.config), str(tmp_path / ("q" + cls)), True)
    try:
        return tc.qualify_class(eng, cls, ds_of(study, key), classify(eng))
    finally:
        eng.close()


def test_sqlite_qualifies_every_class_but_the_hybrid(study, tmp_path):
    for cls, key in (
        ("T01", "cohere"),
        ("T03", "cohere"),
        ("T04", "cohere"),
        ("T05", "cohere"),
        ("T06", "cohere"),
        ("T07", "cohere"),
        ("T02", "nq"),
        (tc.INSERT_BATCH, "nq"),
        (tc.T09, "nq"),
    ):
        f = qualified(study, tmp_path, cls, key, te.TextSQLite(cpus="0", mem_gb=1, config="aligned", dataset=key))
        assert f["outcome"] == "answered" and f["form"] == te.DEFAULT_FORMS[cls][0], (cls, f)


def test_an_adapter_without_a_form_cannot_express_it(study, tmp_path):
    class NoPhrase(te.TextSQLite):
        def q_phrase(self, b):
            raise NotImplementedError("no phrase form in this fake")

    f = qualified(study, tmp_path, "T04", "cohere", NoPhrase(cpus="0", mem_gb=1, config="aligned", dataset="cohere"))
    assert f["outcome"] == "cannot express" and "no phrase form" in f["error"] and f["tried"][0]["status"] == "error"
    f = qualified(study, tmp_path, "T08", "nq", te.TextSQLite(cpus="0", mem_gb=1, config="aligned", dataset="nq"))
    assert f["outcome"] == "cannot express" and "no vector index" in f["error"]


def test_a_second_form_is_a_rewrite_and_a_wrong_form_is_wrong(study, tmp_path):
    class Rewrite(te.TextSQLite):
        FORMS = {"T03": ["q_missing", "q_and"]}

    f = qualified(study, tmp_path, "T03", "cohere", Rewrite(cpus="0", mem_gb=1, config="aligned", dataset="cohere"))
    assert f["outcome"] == "rewrite" and f["form"] == "q_and" and [t["status"] for t in f["tried"]] == ["error", "ok"]

    class Wrong(te.TextSQLite):
        def count_hits(self, b):
            return 10**6

    f = qualified(study, tmp_path, "T03", "cohere", Wrong(cpus="0", mem_gb=1, config="aligned", dataset="cohere"))
    assert f["outcome"] == "wrong" and f["tried"][0]["status"] == "wrong"


def test_a_static_index_is_a_rewrite_for_batches_and_cannot_for_q9(study, tmp_path):
    class Static(te.TextSQLite):
        FORMS = {"insert-batch": ["insert_batch_static", "insert_batch"], "T09": ["insert_visible"]}

        def insert_batch_static(self, docs):
            raise NotImplementedError("the index does not follow inserts")

        def insert_one(self, doc):
            raise NotImplementedError("the index is static")

    f = qualified(study, tmp_path, "insert-batch", "nq", Static(cpus="0", mem_gb=1, config="aligned", dataset="nq"))
    assert f["outcome"] == "rewrite" and f["form"] == "insert_batch"
    f = qualified(study, tmp_path, "T09", "nq", Static(cpus="0", mem_gb=1, config="aligned", dataset="nq"))
    assert f["outcome"] == "cannot express" and "static" in f["error"]


def test_a_failed_poll_is_an_error_not_a_hang(study, tmp_path, monkeypatch):
    monkeypatch.setattr(te, "VISIBLE_CAP_S", 0.05)

    class Lagging(te.TextSQLite):
        def count_hits(self, b):
            return 0

    f = qualified(study, tmp_path, "T09", "nq", Lagging(cpus="0", mem_gb=1, config="aligned", dataset="nq"))
    assert f["outcome"] == "error" and "not searchable" in f["error"]


# ---------------------------------------------------------------- the hybrid class, with a test-only adapter that has a vector top-k


class VecSQLite(te.TextSQLite):
    """TEST ONLY: SQLite with a brute-force vector top-k held in Python. It stands for an adapter whose engine has a vector index."""

    def vector_top(self, qvec, k):
        return data.cosine_top(qvec, self.vec_matrix, self.vec_ids, k)


def test_hybrid_is_fused_in_the_client_and_scored(study, tmp_path, lanes):
    eng = VecSQLite(cpus="0", mem_gb=1, config="aligned", dataset="nq")
    row = run_cell(study, tmp_path, "T08", key="nq", eng=eng)
    assert row["outcome"] == "answered" and row["answer_ok"], row.get("answer_note")
    assert (
        0 < row["ndcg_cut_10"] <= 1
        and 0 < row["recall_100"] <= 1
        and row["judged_queries"] == 12
        and row["hit_count_median"] is None
    )
    ds = ds_of(study, "nq")
    b = ds["bindings"]["T08"][0]
    got = tc.hybrid(eng_open(study, eng, tmp_path), b)["ids"]
    bm = eng.q_or({"op": "or", "terms": b["terms"], "k": 60})["ids"]
    vt = data.cosine_top(eng.qvecs[b["qvec"]], eng.vec_matrix, eng.vec_ids, 60)
    assert got == data.rrf([bm, vt], 60, 10)
    eng.close()


def eng_open(study, eng, tmp_path):
    a, _, work, _ = study
    eng.fresh = False
    eng.open(text_search_cli.store_of(work, "nq", "sqlite", "aligned"), str(tmp_path / "hy"), False)
    tc.attach_vectors(eng, ds_of(study, "nq"))
    return eng


def test_a_wrong_vector_side_is_wrong(study, tmp_path, lanes):
    class Bad(VecSQLite):
        def vector_top(self, qvec, k):
            return list(reversed(super().vector_top(qvec, k)))[:5] + ["nope"]

    row = run_cell(study, tmp_path, "T08", key="nq", eng=Bad(cpus="0", mem_gb=1, config="aligned", dataset="nq"))
    assert row["outcome"] == "wrong" and "differs from brute force" in row["answer_note"]


def test_plain_sqlite_hybrid_is_cannot_express_in_a_row(study, tmp_path, lanes):
    forms = {
        "T08": qualified(
            study, tmp_path, "T08", "nq", te.TextSQLite(cpus="0", mem_gb=1, config="aligned", dataset="nq")
        )
    }
    assert forms["T08"]["outcome"] == "cannot express"
    row = run_cell(study, tmp_path, "T08", key="nq", forms=forms)
    assert row["outcome"] == "cannot express" and "vector" in row["error"] and row["metrics"] == {}


# ---------------------------------------------------------------- engines that are not run are rows, never gaps


def a_stub(name="mongodb_search"):
    """No engine of the roster is a stub any more; the machinery that turns one into `not run` rows is still the lane's, so the tests make one."""
    return te._stub(name, "served", "a class that is not written")


def test_stub_and_unavailable_cells_are_not_run_rows(tmp_path, lanes, monkeypatch):
    monkeypatch.setitem(text_search_cli.ENGINES, "mongodb_search", a_stub())
    assert not te.STUBS and a_stub().STUB and a_stub().unavailable_reason()
    a = argparse.Namespace(
        work=str(tmp_path), backends="mongodb_search,sqlite", only="T02,bulk-load", datasets="nq", configs="aligned"
    )
    cells = {core.cell_id(c): f for c, f in text_search_cli.study_cells(a)}
    assert (
        cells["mongodb_search/text_search_query/beir_nq_small/T02.aligned@-"]["outcome"] == "not run"
        and "stub" in cells["mongodb_search/text_search_query/beir_nq_small/T02.aligned@-"]["error"]
    )
    assert cells["sqlite/text_search_load/beir_nq_small/bulk-load.aligned@-"]["form"] == "ingest"
    monkeypatch.setattr(
        te.TextDuckDB,
        "unavailable_reason",
        classmethod(lambda cls: "the duckdb package is not installed in this environment"),
    )
    a2 = argparse.Namespace(work=str(tmp_path), backends="duckdb", only="T02", datasets="nq", configs="aligned,vendor")
    assert [f["outcome"] for c, f in text_search_cli.study_cells(a2)] == ["not run", "not run"]


def test_duckdb_is_flagged_stricter_in_the_class_bounded():
    assert (
        te.TextDuckDB(durability="bounded").class_flag() == "stricter"
        and te.TextSQLite(durability="bounded").class_flag() is None
    )


def duckdb_ready():
    return te.TextDuckDB.unavailable_reason() is None


def test_duckdb_copy_loads_quoted_fields_with_line_breaks(tmp_path):
    # a small buffer makes a 5 MB file span many parallel chunks, as the 1.39 GB nq corpus does at the default buffer
    duckdb = pytest.importorskip("duckdb")
    import csv
    import random

    rnd = random.Random(2)
    words = ["alpha", "beta", "\n", "\n\n", '""', '"""', "a,b", ",", "\r\n", "gamma"]
    path = str(tmp_path / "load.csv")
    n = 5000
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, quoting=csv.QUOTE_ALL)
        for i in range(n):
            w.writerow(
                [
                    str(i),
                    i % 3,
                    "".join(rnd.choice(words) for _ in range(rnd.randint(0, 20))),
                    " ".join(rnd.choice(words) for _ in range(rnd.randint(0, 400))),
                ]
            )

    def load(options):
        cx = duckdb.connect(config={"threads": 8})
        cx.execute("CREATE TABLE docs (id VARCHAR, share INTEGER, title VARCHAR, text VARCHAR)")
        cx.execute(f"COPY docs FROM '{path}' ({options}, buffer_size 16384)")
        return cx.execute("SELECT count(*) FROM docs").fetchone()[0]

    with pytest.raises(duckdb.NotImplementedException, match="Parallel CSV Reader"):
        load(te.TextDuckDB.COPY_OPTIONS.replace(", PARALLEL false", ""))
    assert load(te.TextDuckDB.COPY_OPTIONS) == n


@pytest.mark.skipif(not duckdb_ready(), reason="the duckdb package or its fts extension is not available here")
@pytest.mark.parametrize("cfg", data.CONFIGS)
def test_duckdb_runs_when_installed(study, tmp_path, lanes, cfg):
    a, root, work, params = study
    b = argparse.Namespace(**dict(vars(a), backend="duckdb", config=cfg, dataset="cohere"))
    assert text_search_cli.cmd_load(b) == 0 and text_search_cli.cmd_qualify(b) == 0
    forms = json.load(open(os.path.join(work, f"forms_duckdb.{cfg}.cohere.json")))
    assert (
        forms["T04"]["outcome"] == forms["T07"]["outcome"] == "cannot express"
        and forms["T09"]["outcome"] == "cannot express"
    )
    assert (
        forms["insert-batch"]["outcome"] == "rewrite"
        and forms["insert-batch"]["form"] == "insert_batch_rebuild"
        and forms["T03"]["outcome"] == "answered"
    )
    ds = text_search_cli.ds_ctx(b, params, "cohere")
    eng = te.TextDuckDB(cpus="0", mem_gb=1, config=cfg, dataset="cohere")
    cell = {
        "backend": "duckdb",
        "lane": tc.LANE_QUERY,
        "scale": "cohere_text",
        "workload": tc.workload_name("T03", cfg),
        "durability_class": "-",
    }
    rows = []
    tc.execute(
        cell,
        eng,
        text_search_cli.store_of(work, "cohere", "duckdb", cfg),
        str(tmp_path / "d"),
        forms,
        ds,
        "0",
        lambda r, hard: rows.append(r),
    )
    assert rows[0]["outcome"] == "answered" and rows[0]["class_flag"] == "stricter"
    assert text_search_cli.cmd_capabilities(b) == 0
    caps = json.load(open(os.path.join(work, f"capabilities_duckdb.{cfg}.json")))
    assert caps["fusion"]["status"] == "cannot"
    # the macro lives in the schema of the index: the probe calls it qualified and reaches the engine in both configurations
    assert caps["bm25_params"]["status"] == "works" and "fts_main_docs.match_bm25(" in caps["bm25_params"]["statement"]


# ---------------------------------------------------------------- the command line steps


def test_cli_steps_on_a_tiny_root(study, tmp_path, capsys):
    a0, root, work0, params = study
    work = str(tmp_path / "work")
    shutil.copytree(work0, work)
    a = argparse.Namespace(**dict(vars(a0), work=work))
    assert text_search_cli.cmd_qualify(a) == 0
    forms = json.load(open(os.path.join(work, "forms_sqlite.aligned.nq.json")))
    assert (
        set(forms) == {"T02", "T08", "insert-batch", "T09"}
        and forms["T08"]["outcome"] == "cannot express"
        and forms["T02"]["outcome"] == "answered"
    )
    assert text_search_cli.cmd_capabilities(a) == 0 and "bm25_params cannot" in capsys.readouterr().out
    caps = json.load(open(os.path.join(work, "capabilities_sqlite.aligned.json")))
    assert (
        caps["bm25_params"]["status"] == "cannot"
        and caps["analyzer_choice"]["status"] == "works"
        and caps["fusion"]["status"] == "cannot"
    )
    assert text_search_cli.cmd_check_data(a) == 0  # a damaged data root stops every step before a row exists:
    copy = str(tmp_path / "root")
    shutil.copytree(root, copy)
    with open(os.path.join(copy, "cohere", data.CORPUS), "a") as fh:
        fh.write(json.dumps({"_id": "zz", "title": "", "text": "extra"}) + "\n")
    bad = argparse.Namespace(**dict(vars(a), data_root=copy))
    assert (
        text_search_cli.cmd_check_data(bad) == 1
        and text_search_cli.cmd_prepare(bad) == 1
        and text_search_cli.cmd_load(bad) == 1
    )


def test_make_inputs_command(tmp_path, lanes):  # `main` calls `setup`: the fixture puts the table lanes' settings back
    root = str(tmp_path / "r")
    assert (
        text_search_cli.main(
            ["make-inputs", "--data-root", root, "--synthetic", "--profile", "smoke", "--n-docs", "30"]
        )
        == 0
    )
    man, probs = data.check_manifest(root)
    assert (
        probs == []
        and man["datasets"]["nq"]["documents"] == 30
        and text_search_cli.main(["make-inputs", "--data-root", str(tmp_path / "none")]) == 1
    )
    assert (
        text_search_cli.main(["make-inputs", "--data-root", root, "--adopt", "nq", "--profile", "smoke"]) == 0
        and json.load(open(os.path.join(root, "inputs.json")))["synthetic"] is False
    )


# ---------------------------------------------------------------- the passes are the table lanes' own


def test_no_pass_logic_is_copied():
    names = (
        "def build_schedule",
        "def schedule_check",
        "def parallel_pass",
        "def solo_pass",
        "def run_unit",
        "def verdicts",
        "def aa_control",
        "def welch",
        "def verdict(",
        "def verdict_oltp",
        "def class_verdict",
        "def anchor_drift",
        "def filler_gap_gate",
    )
    for f in os.listdir(TX):
        if f.endswith(".py"):
            assert not any(n in open(os.path.join(TX, f), encoding="utf-8").read() for n in names), f
    assert text_search_cli.driver is driver and text_search_cli.analyze is analyze and text_search_cli.core is core


def _fake_rows(cells, anchors=6):
    rows, t = [], 0.0
    for c in cells:
        for mode, n in (("solo", 5), ("anchor", anchors), ("parallel", 5)):
            for i in range(n):
                t += 1
                rows.append(
                    dict(
                        c,
                        mode=mode,
                        role="data",
                        valid=True,
                        outcome="answered",
                        metrics={"median_ms": 0.1 + 0.0001 * i},
                        t0=t,
                        t1=t + 0.5,
                        wall_s=1.0,
                        engine_version="v",
                        exec_t0=t,
                        exec_t1=t + 0.5,
                    )
                )
    return rows


def test_schedule_and_verdicts_over_text_cells(lanes):
    cells = tc.cell_list(["sqlite", "duckdb"], "cohere_text")
    stats = [
        {
            "id": core.cell_id(c),
            "rss": 1.0 + i % 7,
            "io_rate": float(i % 5),
            "cores": float(i % 3),
            "heat": float(i % 4),
            "wall": 1.0 + i % 5,
        }
        for i, c in enumerate(cells)
    ]
    sched = core.build_schedule(stats)
    assert core.schedule_check(sched) == []
    rounds = {
        c: set(range(n)) for c, n in sched["needed"].items()
    }  # the runs each cell needs from the shared queue (#378)
    for c in cells:
        assert len(rounds[core.cell_id(c)]) == core.N_RUNS, core.cell_id(c)
    fake = _fake_rows(cells)
    v = analyze.verdicts(
        fake + [dict(r, aa_copy=True) for r in fake if core.cell_id(r) == sched["aa"]["cell"]], sched["classes"]
    )  # the A/A copy is the control cell run again
    assert (
        v["aa"] is not None
        and v["aa"]["verdict"] in ("PASS", "FAIL", "UNDECIDED", "NOT-DECIDABLE")
        and v["aa"]["copy"].endswith(core.AA_SUFFIX)
        and len(v["cells"]) == len(cells)
    )
    assert "/text_search_query/" in analyze.table(v)


def test_table_lanes_are_unchanged_without_setup():
    assert core.LANES == ["table_olap", "table_oltp"] and not core.is_oltp("x/text_search_write/s/T09.aligned@strict")
    assert core.runs_per_side("x/table_oltp/s/insert@strict") == core.N_RUNS


def test_setup_names_the_lanes_and_the_driver(lanes):
    assert (
        core.HARNESS == "text_search_lane/1"
        and core.LANES == [tc.LANE_QUERY, tc.LANE_LOAD, tc.LANE_WRITE]
        and driver.CLI.endswith("text_search_cli.py")
    )
    assert (
        core.is_oltp("x/text_search_write/s/T09.aligned@strict")
        and not core.is_oltp("x/text_search_query/s/T02.aligned@-")
        and not core.is_oltp("x/text_search_load/s/bulk-load.aligned@-")
    )
    assert (
        core.runs_per_side("x/text_search_query/s/T02.aligned@-") == core.N_RUNS == 5
        and core.runs_per_side("x/text_search_write/s/T09.aligned@strict") == core.N_RUNS
    )


# ---------------------------------------------------------------- the registration and the code agree


def test_prereg_states_the_constants():
    assert data.SEED == core.SEED == 20261203 and data.WARM_SHARE == 0.10
    for needle in (
        "`W=3`",
        "cap 300 s",
        "`K_BOUND` 3.2",
        "bound floor 0.03",
        "NOT-DECIDABLE limit 0.10",
        "`AA_BAND` 0.03",
        "10000 bootstrap",
        "filler gap gate of 15 ms",
        "nDCG@10",
        "recall@100",
        "`strict`",
        "`bounded`",
        "one class",
        "bulk-load path",
        "decided on 2026-12-07",
        "## 12. Placeholders and unverified statements",
        "aligned",
        "vendor idiom",
        "`cannot express`",
        "reciprocal rank fusion",
        "[^\\W_]+",
        "pytrec_eval",
        "`stricter`",
    ):
        assert needle in PREREG, needle
    assert "PLACEHOLDER" not in PREREG and "UNVERIFIED" not in PREREG  # the freeze: every open value is decided (#343)
    assert (
        core.W_TIMED,
        core.CAP_S,
        core.K_BOUND,
        core.BOUND_MIN,
        core.BOUND_MAX,
        core.AA_BAND,
        core.BOOT,
        core.FILLER_GAP_MAX_S,
    ) == (
        3,
        300,
        3.2,
        0.03,
        0.10,
        0.03,
        10000,
        0.015,
    )
    assert data.TOKEN_RE.pattern == r"[^\W_]+" and tc.INGEST_CAP_S == 3600 and "3,600 s" in PREREG
    for c, row in tc.BY_ID.items():
        assert f"| {c} |" in PREREG or f"| {c} " in PREREG, c
    for key, d in data.DATASETS.items():
        if d["md5"]:
            assert d["md5"] in PREREG
    p = data.PROFILES["small"]
    for v in (p["per_decile"], p["per_class"], p["share_lt"]):
        assert str(v) in PREREG
    for needle in (f"{p['inserts']:,}", str(p["insert_batch"]), str(p["t09_ops"])):
        assert needle in PREREG, needle


def test_prereg_has_no_results_and_neutral_wording():
    # the generated durability table holds the loss windows of design 6.6 (settings such as 100 ms), which are not results
    own = re.sub(re.escape(bc.BLOCK_BEGIN) + ".*?" + re.escape(bc.BLOCK_END), "", PREREG, flags=re.S)
    assert own != PREREG
    assert not re.search(
        r"\d+(\.\d+)? ?(ms|percent faster|x faster|ops/s|qps)\b",
        own.replace("15 ms", "").replace("10 percent of", "").replace("90 percent", ""),
    )
    assert "—" not in PREREG and "–" not in PREREG and "ArcadeDB's gaps" not in PREREG
    for name in (
        "SQLite",
        "DuckDB",
        "Elasticsearch",
        "ArcadeDB",
        "ArangoDB",
        "MongoDB",
        "Neo4j",
        "CrateDB",
        "SurrealDB",
        "PostgreSQL",
    ):
        assert name in PREREG, name
    for name in te.STUBS:
        assert name in te.STUBS and te.STUBS[name].STUB
    assert not re.search(r"pip install", PREREG + open(os.path.join(TX, "text_search_cli.py")).read())


# ---------------------------------------------------------------- the class `bounded` and the `strict` check cell (design 3.0 and 6.6, #354)


def test_bounded_is_the_default_class_and_only_the_two_classes_are_registered():
    assert (
        te.TextSQLite().durability == "bounded"
        and te.TextDuckDB().durability == "bounded"
        and a_stub()().durability == "bounded"
    )
    assert te.TextSQLite(durability="strict").durability == "strict"
    for bad in ("loose", "none", ""):
        with pytest.raises(ValueError, match="bounded"):
            te.TextSQLite(durability=bad)
    assert bc.class_of_cell("-") == "bounded" and bc.class_of_cell("strict") == "strict"


@pytest.mark.parametrize("cls,sync", (("bounded", "NORMAL"), ("strict", "FULL")))
def test_sqlite_sets_the_class_explicitly_and_reads_it_back(tmp_path, cls, sync):
    eng = te.TextSQLite(cpus="0", mem_gb=1, durability=cls)
    eng.fresh = True
    eng.open(None, str(tmp_path / "r"), True)
    try:
        assert (
            eng.settings()["synchronous"] == sync
            and eng.settings()["journal_mode"] == "WAL"
            and eng.settings_ok() == (True, {})
        )
        assert eng.durability_readback() == {"synchronous": sync, "journal_mode": "WAL"}
        f = eng.durability_fields()
        assert (
            f["durability_setting"] == ("WAL, `synchronous=NORMAL`" if cls == "bounded" else "WAL, `synchronous=FULL`")
            and f["durability_readback"]["synchronous"] == sync
        )
        assert f["durability_design_row"] == "SQLite (also under sqlite-vec)"
    finally:
        eng.close()


def test_a_setting_that_did_not_take_is_not_the_class(tmp_path):
    eng = te.TextSQLite(cpus="0", mem_gb=1, durability="bounded")
    eng.fresh = True
    eng.open(None, str(tmp_path / "r"), True)
    eng.cx.execute("PRAGMA synchronous=FULL")  # something changed the connection after the open
    ok, bad = eng.settings_ok()
    eng.close()
    assert not ok and bad["synchronous"] == ("FULL", "NORMAL")


def test_the_cell_list_has_bounded_cells_and_one_strict_check_cell_per_engine_with_a_bounded_setting():
    small = tc.cell_list(["sqlite", "duckdb", "neo4j", "elasticsearch", "surrealdb"], "beir_nq_small")
    checks = {(c["backend"], c["workload"]) for c in small if c["durability_class"] == "strict"}
    # sqlite and elasticsearch can loosen the commit; duckdb and neo4j sync at every commit (flag `stricter`: the one cell); surrealdb has no row in 6.6 yet
    assert checks == {("sqlite", "T09.aligned"), ("elasticsearch", "T09.aligned"), ("surrealdb", "T09.aligned")}
    assert {
        c["durability_class"] for c in small if c["lane"] == tc.LANE_WRITE and c["backend"] in ("duckdb", "neo4j")
    } == {"bounded"}
    for scale in ("cohere_text", "beir_hotpotqa_large"):  # the check cell is at the small size of one dataset only
        assert not [c for c in tc.cell_list(["sqlite"], scale) if c["durability_class"] == "strict"]
    twin = {c["workload"] for c in small if c["backend"] == "sqlite" and c["durability_class"] == "bounded"}
    assert "T09.aligned" in twin
    assert (
        bc.flag_of("duckdb") == "stricter"
        and bc.flag_of("neo4j") == "stricter"
        and bc.flag_of("lancedb") == "class unreachable"
    )


def test_a_write_row_carries_class_setting_readback_window_and_flag(study, tmp_path, lanes):
    for cls, sync in (("bounded", "NORMAL"), ("strict", "FULL")):
        row = run_cell(study, tmp_path, tc.T09, "aligned", cls)
        assert (
            row["durability_class"] == cls
            and row["durability_readback"]["synchronous"] == sync
            and row["durability_class_engine"] == cls
        )
        assert row["durability_setting"].endswith(f"`synchronous={sync}`") and row["durability_design_row"].startswith(
            "SQLite"
        )
        assert (row["loss_window"], row["loss_window_fits_1s"]) == bc.window_of(
            "sqlite", cls
        ) and "class_flag" not in row
    bounded = run_cell(study, tmp_path, tc.T09, "aligned", "bounded")
    assert bounded["loss_window_fits_1s"] == "no" and "WAL checkpoint" in bounded["loss_window"]
    q = run_cell(
        study, tmp_path, "T02", "aligned", "-"
    )  # a read-only cell: no class, the engine opened in the default one
    assert (
        q["durability_class"] == "-"
        and q["durability_class_engine"] == "bounded"
        and q["durability_readback"]["synchronous"] == "NORMAL"
    )


def test_a_cell_runs_only_in_an_engine_opened_in_its_class(study, tmp_path, lanes):
    strict_engine = te.TextSQLite(cpus="0", mem_gb=1, durability="strict", config="aligned", dataset="nq")
    with pytest.raises(ValueError, match="opened in 'strict'"):
        run_cell(study, tmp_path, tc.T09, "aligned", "bounded", eng=strict_engine)


def test_the_check_cells_are_solo_only_with_three_repetitions(study, tmp_path, lanes, monkeypatch):
    a, root, work, params = study
    seen = {"solo": [], "static": []}
    monkeypatch.setattr(text_search_cli.driver, "static_rows", lambda ctx, cells: seen["static"].extend(cells))
    monkeypatch.setattr(
        text_search_cli.driver,
        "solo_pass",
        lambda ctx, cells, reps=None, **k: seen["solo"].append((reps, [c["durability_class"] for c, ok in cells])),
    )
    a2 = argparse.Namespace(
        work=work,
        backends="sqlite",
        only="T09",
        datasets="nq",
        configs="aligned",
        reps=5,
        data_root=root,
        nice=None,
        solo_cpus="0",
        workers=None,
        budget_gb=None,
        margin_mb=None,
        run_name="t",
        allow_foreign=True,
        gate_wait_s=1,
        mem_gb=1,
    )
    forms = {"T09": {"form": "insert_visible", "outcome": "answered"}}
    monkeypatch.setattr(text_search_cli, "read_json", lambda path: forms)
    monkeypatch.setattr(
        os.path, "exists", lambda path, _e=os.path.exists: True if "forms_sqlite" in str(path) else _e(path)
    )
    text_search_cli.cmd_solo(a2)
    assert seen["solo"] == [(5, ["bounded"]), (3, ["strict"])]
    cs = [c for c, f in text_search_cli.study_cells(a2)]
    assert [c["durability_class"] for c in cs if tc.is_check_cell(c)] == ["strict"]


def test_the_parallel_pass_and_the_verdicts_leave_the_check_cells_out(study, tmp_path, lanes, monkeypatch):
    a, root, work, params = study
    w = str(tmp_path / "w")
    os.makedirs(w)
    cells = tc.cell_list(["sqlite"], "beir_nq_small", configs=("aligned",))
    rows = [
        dict(c, mode="solo", role="data", valid=True, outcome="answered", metrics={"median_ms": 1.0})
        for c in cells
        if c["lane"] == tc.LANE_WRITE
    ]
    assert {r["durability_class"] for r in rows} == {"bounded", "strict"}
    with open(os.path.join(w, "rows.jsonl"), "w") as fh:
        fh.write("".join(json.dumps(r) + "\n" for r in rows))
    got = {}
    monkeypatch.setattr(
        text_search_cli.analyze,
        "solo_stats",
        lambda rs: got.setdefault("plan", [r["durability_class"] for r in rs]) and [],
    )
    monkeypatch.setattr(text_search_cli.core, "build_schedule", lambda st: {"needed": {}, "cells": {}})
    monkeypatch.setattr(text_search_cli.core, "schedule_check", lambda sched: [])
    text_search_cli.cmd_plan(argparse.Namespace(work=w, allow_problems=True))
    assert set(got["plan"]) == {"bounded"}
    monkeypatch.setattr(
        text_search_cli.analyze,
        "verdicts",
        lambda rs, classes: (
            got.setdefault("verdicts", [r["durability_class"] for r in rs])
            and {"cells": {}, "aa": None, "engine_versions": {}}
        ),
    )
    monkeypatch.setattr(text_search_cli.analyze, "table", lambda v: "")
    text_search_cli.cmd_analyze(argparse.Namespace(work=w))
    assert set(got["verdicts"]) == {"bounded"}


def test_a_stricter_engine_is_flagged_on_the_row_and_has_the_one_cell():
    assert (
        te.TextDuckDB().class_flag() == "stricter"
        and te.TextNeo4j().class_flag() == "stricter"
        and te.TextElasticsearch().class_flag() is None
    )
    f = bc.row_fields("duckdb", "bounded", {"fsync": "at commit"})
    assert f["durability_setting"] == "none: no relaxed setting" and f["loss_window_fits_1s"] == "not applicable"


def test_an_engine_without_a_row_in_the_design_says_so():
    assert a_stub().DESIGN_ROW == "mongodb" and bc.has_check_cell(None)
    f = bc.not_in_design("surrealdb")
    assert f["durability_setting"] == "no row in design 6.6" and f["loss_window"] == "not verified"


def test_the_durability_step_counts_syncs_at_both_classes(study, tmp_path):
    import shutil as sh

    if sh.which("strace") is None:
        pytest.skip("no strace on this host")
    a, root, work0, params = study
    a2 = argparse.Namespace(
        **dict(vars(a), work=str(tmp_path / "w"), commits=60, cpus="")
    )  # no taskset in a test: the tracer runs where the test runs
    os.makedirs(a2.work)
    rc = text_search_cli.cmd_durability(a2)
    out = json.load(open(os.path.join(a2.work, "durability_sqlite.json")))
    if out["bounded"]["sync_count"].get("status") == "not run":
        pytest.skip("the tracer cannot run here: " + out["bounded"]["sync_count"]["reason"])
    assert rc == 0 and out["bounded"]["sync_check"]["status"] == "ok" and out["strict"]["sync_check"]["status"] == "ok"
    assert (
        out["bounded"]["sync_check"]["calls_per_commit"]
        < 0.25
        <= 1.0
        <= out["strict"]["sync_check"]["calls_per_commit"]
    )
    assert out["bounded"]["settings_ok"] and out["strict"]["settings_ok"]


def test_a_served_engine_without_a_server_counter_is_not_run_not_failed(study, tmp_path, monkeypatch):
    """A tracer on the client process sees no call of a server in a container: a zero there is not a count and must not read as `not strict`."""
    a, root, work0, params = study
    monkeypatch.setattr(te.TextSQLite, "klass", "served")
    a2 = argparse.Namespace(**dict(vars(a), work=str(tmp_path / "w"), commits=5, cpus=""))
    os.makedirs(a2.work)
    assert text_search_cli.cmd_durability(a2) == 0
    out = json.load(open(os.path.join(a2.work, "durability_sqlite.json")))
    for cls in ("bounded", "strict"):
        assert (
            out[cls]["sync_check"]["status"] == "not run"
            and "served engine" in out[cls]["sync_check"]["reason"]
            and out[cls]["settings_ok"]
        )


def test_postgres_counts_the_server_fsyncs_from_its_own_counter(monkeypatch):
    calls, fsyncs = [], iter([10, 310])

    class Cx:
        def execute(self, sql, *a):
            calls.append(sql)
            return self

        def fetchone(self):
            return (next(fsyncs),)

    e = te.TextPostgres(durability="strict")
    e.cx = Cx()
    monkeypatch.setattr(e, "commit_probe", lambda d: calls.append("commit"))
    monkeypatch.setattr(te.time, "sleep", lambda s: None)
    got = e.server_sync_count([{"id": "w%d" % i} for i in range(300)])
    assert got["calls"] == 300 and got["commits"] == 300 and "pg_stat_io" in got["tracer"]
    assert (
        calls[0] == "SET statement_timeout = '60s'"
        and calls[1] == "SELECT pg_stat_force_next_flush()"
        and "object = 'wal'" in calls[2]
        and calls.count("commit") == 300
    )
    assert bc.sync_check_for("postgresql", "strict", got["calls"], got["commits"])["status"] == "ok"


def test_the_registration_has_the_generated_durability_table_and_no_strict_only_note():
    keys = sorted(
        [
            "sqlite",
            "duckdb",
            "elasticsearch",
            "arcadedb",
            "arangodb",
            "mongodb",
            "neo4j",
            "cratedb",
            "surrealdb_served",
            "postgresql",
        ],
        key=lambda k: bc.ROWS[k]["label"],
    )
    assert bc.generated_block(keys) in PREREG
    assert "until the kit follows" not in PREREG and "still name the `strict`" not in PREREG
    assert "the write cells run at `bounded`" in PREREG and "`T09.aligned@strict`" in PREREG
    assert "the engine is configured strict" not in PREREG and "not built in this harness yet" not in PREREG


def test_unverified_items_are_listed_in_the_registration():
    tail = PREREG.split("## 12. Placeholders and unverified statements")[1].split("## 13.")[0]
    for needle in (
        "exact analyzer equivalence",
        "case folding",
        "SQLite 3.46.1",
        "STRICT_MODE false",
        "vendor's own guide",
    ):
        assert needle in tail, needle


def test_run_script_parses():
    import subprocess

    assert subprocess.run(["bash", "-n", os.path.join(TX, "run_ab.sh")]).returncode == 0


# ---------------------------------------------------------------- PostgreSQL tsvector (no docker here: the statements and settings, the running engine is the adapter smoke's)


def test_postgres_text_class_is_real_and_not_a_stub():
    assert (
        "postgresql" in te.ENGINES
        and "postgresql" not in te.STUBS
        and te.TextPostgres.klass == "served"
        and not te.TextPostgres.STUB
    )
    assert te.TextPostgres.unavailable_reason() is None and set(te.TextPostgres.ANALYZER) == set(data.CONFIGS)
    assert te.TextPostgres.DESIGN_ROW == data.ENGINE_DESIGN_ROW["postgresql"]


def test_postgres_text_applies_the_class_settings_and_reads_them_back():
    b, s = te.TextPostgres(durability="bounded"), te.TextPostgres(durability="strict")
    assert b.expected_settings()["synchronous_commit"] == "off" and b.expected_settings()["fsync"] == "on"
    assert s.expected_settings()["synchronous_commit"] == "on" and s.expected_settings()["fsync"] == "on"
    assert b.class_flag() is None and bc.has_check_cell("postgresql")


def test_postgres_text_statements():
    e = te.TextPostgres(config="aligned")
    assert e._tsq({"op": "or", "terms": ["a", "b"]}) == "'a' | 'b'"
    assert e._tsq({"op": "and", "terms": ["a", "b"]}) == "'a' & 'b'"
    assert e._tsq({"op": "phrase", "terms": ["a", "b"]}) == "'a' <-> 'b'"
    assert e._tsq({"op": "prefix", "terms": ["ab"]}) == "'ab':*"
    assert e._tsq({"op": "term", "terms": ["o'x"]}) == "'o''x'"  # a term is a quoted lexeme, never an operator
    where, params = e._where({"op": "filtered", "terms": ["a", "b"], "filter": {"share_lt": 10}})
    assert where == "tsv @@ to_tsquery('simple', %s) AND share < %s" and params == ("'a' | 'b'", 10)
    assert (
        te.TextPostgres(config="vendor")._where({"op": "and", "terms": ["a"]})[0] == "tsv @@ to_tsquery('english', %s)"
    )
    assert (
        "regexp_replace(contents, '[^[:alnum:]]+'" in e._tsv_expr()
        and "'english'" in te.TextPostgres(config="vendor")._tsv_expr()
    )


def test_postgres_text_says_what_it_cannot_express():
    e = te.TextPostgres()
    for f in (lambda: e.vector_top([0.0], 3), e.cap_bm25_params):
        with pytest.raises(NotImplementedError):
            f()


# ---------------------------------------------------------------- Elasticsearch (no docker here: the requests and settings; the running engine is the adapter smoke's)


def test_elasticsearch_text_class_is_real_and_not_a_stub():
    assert (
        "elasticsearch" in te.ENGINES
        and "elasticsearch" not in te.STUBS
        and te.TextElasticsearch.klass == "served"
        and not te.TextElasticsearch.STUB
    )
    assert (
        set(te.TextElasticsearch.ANALYZER) == set(data.CONFIGS)
        and te.TextElasticsearch.DESIGN_ROW == data.ENGINE_DESIGN_ROW["elasticsearch"]
    )
    assert "sha256:" in te.ES_IMAGE and ":latest" not in te.ES_IMAGE


def test_a_fresh_elasticsearch_index_of_the_strict_class_is_set_strict(tmp_path, monkeypatch):
    """The durability step opens a fresh index at each class: the strict one must carry `request`, not the load's `async` (mini text-qualify at 671c0f44)."""
    puts = []

    class Indices:
        def create(self, **kw):
            puts.append(("create", kw["settings"]["index.translog.durability"]))

        def put_settings(self, index, settings):
            puts.append(("put", settings["index.translog.durability"]))

    class Es:
        indices = Indices()

    monkeypatch.setattr(te.tl, "_sh", lambda *a, **k: None)
    for cls, want in (("bounded", [("create", "async")]), ("strict", [("create", "async"), ("put", "request")])):
        puts.clear()
        e = te.TextElasticsearch(durability=cls)
        e.fresh = True
        monkeypatch.setattr(e, "_start", lambda vol: Es())
        e.open(None, str(tmp_path / cls), True)
        assert puts == want


def test_a_fresh_cratedb_table_of_the_strict_class_is_set_strict(tmp_path, monkeypatch):
    sql = []

    class Cur:
        def execute(self, q, *a):
            sql.append(q)

    monkeypatch.setattr(te.tl, "_sh", lambda *a, **k: None)
    for cls in ("bounded", "strict"):
        sql.clear()
        e = te.TextCrateDB(durability=cls)
        e.fresh, e.cur = True, Cur()
        monkeypatch.setattr(e, "_start", lambda vol: None)
        monkeypatch.setattr(e, "_wait_green", lambda: None)
        e.open(None, str(tmp_path / cls), True)
        alters = [q for q in sql if q.startswith("ALTER TABLE docs SET")]
        assert alters == ([] if cls == "bounded" else [alters[0]]) and (cls == "bounded" or "'REQUEST'" in alters[0])


def test_elasticsearch_text_class_settings_and_requests():
    b, s = te.TextElasticsearch(durability="bounded"), te.TextElasticsearch(durability="strict")
    assert b.expected_settings() == {
        "index.translog.durability": "async",
        "index.translog.sync_interval": "1s",
    } and s.expected_settings() == {"index.translog.durability": "request"}
    assert b.class_flag() is None
    assert b._query({"op": "and", "terms": ["a", "b"]}) == {
        "multi_match": {"query": "a b", "fields": ["contents"], "type": "cross_fields", "operator": "and"}
    }
    assert b._query({"op": "phrase", "terms": ["a", "b"]})["multi_match"]["type"] == "phrase"
    assert b._query({"op": "prefix", "terms": ["ab"]}) == {"prefix": {"contents": {"value": "ab"}}}
    f = b._query({"op": "filtered", "terms": ["a"], "filter": {"share_lt": 7}})
    assert f["bool"]["filter"] == [{"range": {"share": {"lt": 7}}}]
    v = te.TextElasticsearch(config="vendor")
    assert v._query({"op": "prefix", "terms": ["ab"]})["bool"]["should"] == [
        {"prefix": {"title": {"value": "ab"}}},
        {"prefix": {"text": {"value": "ab"}}},
    ]
    settings, mappings = b._index_body(refresh=False)
    assert (
        settings["similarity"]["default"] == {"type": "BM25", "k1": 1.2, "b": 0.75}
        and settings["refresh_interval"] == "-1"
        and mappings["properties"]["contents"]["analyzer"] == "aligned"
    )
    assert (
        "similarity" not in v._index_body(refresh=False)[0]
        and v._index_body(refresh=False)[1]["properties"]["title"]["analyzer"] == "english"
    )


def test_elasticsearch_hybrid_class_uses_dense_vector_and_knn(monkeypatch):
    """T08 for Elasticsearch: the vector side is the engine's own `dense_vector` field with HNSW and the `knn` search, not a declared `cannot express` (#332)."""
    calls = []

    class Indices:
        def put_mapping(self, **kw):
            calls.append(("put_mapping", kw))

        def refresh(self, **kw):
            calls.append(("refresh", kw))

    class ES:
        indices = Indices()

        def search(self, **kw):
            calls.append(("search", kw))
            return {"hits": {"hits": [{"_id": "d2"}, {"_id": "d1"}]}}

    import sys
    import types

    helpers = types.ModuleType("elasticsearch.helpers")  # the client is not a CI dependency: a stub carries `bulk`
    pkg = types.ModuleType("elasticsearch")
    pkg.helpers = helpers
    monkeypatch.setitem(sys.modules, "elasticsearch", pkg)
    monkeypatch.setitem(sys.modules, "elasticsearch.helpers", helpers)
    bulk = []
    monkeypatch.setattr(helpers, "bulk", lambda es, actions, **kw: bulk.extend(actions), raising=False)
    e = te.TextElasticsearch()
    e.es = ES()
    e.attach_vectors(["d1", "d2"], [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]])
    e.attach_vectors(
        ["d1", "d2"], [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]]
    )  # the same store again: the field is there, nothing is indexed twice
    put = [c for c in calls if c[0] == "put_mapping"]
    assert len(put) == 1 and put[0][1]["properties"]["vec"] == {
        "type": "dense_vector",
        "dims": 3,
        "index": True,
        "similarity": "cosine",
        "index_options": {"type": "hnsw"},
    }
    assert (
        [a["_id"] for a in bulk] == ["d1", "d2"]
        and bulk[0]["doc"] == {"vec": [1.0, 0.0, 0.0]}
        and all(a["_op_type"] == "update" for a in bulk)
    )
    assert e.vector_top([0.0, 1.0, 0.0], 60) == ["d2", "d1"]
    kw = [c for c in calls if c[0] == "search"][0][1]
    assert (
        kw["knn"] == {"field": "vec", "query_vector": [0.0, 1.0, 0.0], "k": 60, "num_candidates": 600}
        and kw["size"] == 60
    )


def test_settle_is_a_noop_for_engines_without_a_refresh_interval():
    assert te.TextPostgres().settle() is None and te.TextSQLite().settle() is None


def test_cratedb_is_a_served_class_and_builds_its_match_predicates():
    assert (
        "cratedb" in te.ENGINES
        and "cratedb" not in te.STUBS
        and te.TextCrateDB.klass == "served"
        and te.TextCrateDB.IMAGE.startswith("crate@sha256:")
    )
    e = te.TextCrateDB(config="aligned")
    assert e._where({"op": "phrase", "terms": ["a", "b"]}) == ("MATCH(contents, ?) USING phrase", ["a b"])
    assert e._where({"op": "and", "terms": ["a", "b"], "filter": {"share_lt": 5}}) == (
        "MATCH(contents, ?) USING best_fields WITH (operator = 'and') AND share < ?",
        ["a b", 5],
    )
    v = te.TextCrateDB(config="vendor")
    assert (
        v._where({"op": "and", "terms": ["a"]})[0]
        == "MATCH((title, text), ?) USING cross_fields WITH (operator = 'and')"
    )
    assert v._where({"op": "prefix", "terms": ["ab"]})[0] == "MATCH((title, text), ?) USING phrase_prefix"
    assert (
        "TOKEN_FILTERS" not in e._ddl() and "'aligned'" in e._ddl() and "'english'" in v._ddl() and "SHARDS" in e._ddl()
    )
    with pytest.raises(NotImplementedError):
        e.cap_bm25_params()


def test_surrealdb_is_a_served_class_and_builds_its_match_predicates():
    assert (
        "surrealdb" in te.ENGINES
        and "surrealdb" not in te.STUBS
        and te.TextSurreal.klass == "served"
        and te.TextSurreal.DESIGN_ROW == "surrealdb_served"
    )
    assert (
        te.ts.SURREAL_IMAGE.startswith("surrealdb/surrealdb@sha256:")
        and te.data.ENGINE_DESIGN_ROW["surrealdb"] == "surrealdb_served"
    )
    e = te.TextSurreal(config="aligned")
    assert e._where({"op": "or", "terms": ["a", "b"]}) == ("contents @0,OR@ $q", {"q": "a b"})
    assert e._where({"op": "and", "terms": ["a", "b"], "filter": {"share_lt": 5}}) == (
        "contents @0,AND@ $q AND share < $s",
        {"q": "a b", "s": 5},
    )
    assert (
        "blank, punct FILTERS lowercase" in e.ANALYZER_DDL["aligned"]
        and "snowball(english)" in e.ANALYZER_DDL["vendor"]
        and "BM25(1.2, 0.75)" in e.cap_bm25_params()
    )
    assert e.prepare_rows([("d1", 7, "T", "x")], "")[0] == {"id": "d1", "docid": "d1", "share": 7, "contents": "T\nx"}
    assert te.TextSurreal(config="vendor").prepare_rows([("d1", 7, "T", "x")], "")[0]["title"] == "T"
    for form in ("q_phrase", "q_prefix"):
        with pytest.raises(NotImplementedError, match="v3.2.6"):
            getattr(e, form)({"op": "phrase", "terms": ["a", "b"], "k": 10})


def test_arcadedb_text_class_is_real_with_its_own_job_and_packages():
    assert "arcadedb_embedded" in te.ENGINES and "arcadedb_embedded" not in te.STUBS and "arcadedb" not in te.ENGINES
    c = te.ENGINES["arcadedb_embedded"]
    assert c.OWN_JOB and c.JAVA == "21" and c.EXTRA_DEPS == ["arcadedb-jvm==26.11.1"] and c.klass == "in-process"


def test_arcadedb_text_class_statements_and_phrase_form():
    e = te.TextArcadeDB(cpus="0", mem_gb=1, config="aligned", dataset="nq")
    assert e.CLASS_SETTINGS[e.durability] == {"txWalFlush": 0} and te.TextArcadeDB(durability="strict").CLASS_SETTINGS[
        "strict"
    ] == {"txWalFlush": 1}
    assert (
        e._lucene({"op": "and", "terms": ["a", "b"]}) == "+a +b"
        and e._lucene({"op": "or", "terms": ["a", "b"]}) == "a b"
        and e._lucene({"op": "prefix", "terms": ["ab"]}) == "ab*"
    )
    assert "WhitespaceAnalyzer" in e._meta() and '"bm25_k1": 1.2' in e._meta() and '"bm25_b": 0.75' in e._meta()
    assert (
        e._where({"op": "or", "terms": ["a"], "filter": {"share_lt": 10}})[0]
        == "SEARCH_INDEX('docs[tokens]', ?) = true AND share < ?"
    )
    v = te.TextArcadeDB(cpus="0", mem_gb=1, config="vendor", dataset="nq")
    assert "EnglishAnalyzer" in v._meta() and v._where({"op": "or", "terms": ["a"]})[0].startswith(
        "SEARCH_FIELDS(['title', 'text']"
    )
    with pytest.raises(NotImplementedError, match="26.12.1"):
        e.q_phrase({"op": "phrase", "terms": ["a", "b"], "k": 10})
    assert e._doc_row({"id": "1", "share": 3, "title": "Foo_bar", "text": "it's"}) == (
        "1",
        3,
        "Foo_bar\nit's",
        "foo bar it s",
    )


def test_arcadedb_server_text_class_is_the_served_arm_of_the_same_statements():
    c = te.ENGINES["arcadedb_server"]
    assert (
        c is sys.modules["text_search_engine_arcadedb_server"].TextArcadeServer
        and c.klass == "served"
        and c.DESIGN_ROW
        == "arcadedb"
        == te.data.ENGINE_DESIGN_ROW["arcadedb_server"]
        == te.data.ENGINE_DESIGN_ROW["arcadedb_embedded"]
    )
    assert c.IMAGE.startswith("arcadedata/arcadedb@sha256:22a049898f34") and not getattr(c, "OWN_JOB", False)
    assert issubclass(c, te.ArcadeTextSql) and issubclass(te.TextArcadeDB, te.ArcadeTextSql)
    b, s = c(durability="bounded"), c(durability="strict")
    assert (
        b.expected_settings() == {"txWalFlush": 0}
        and s.expected_settings() == {"txWalFlush": 1}
        and b.class_flag() is None
    )
    v = c(config="vendor")
    assert (
        b._lucene({"op": "phrase", "terms": ["a", "b"]}) == '"a b"'
        and b._lucene({"op": "and", "terms": ["a", "b"]}) == "+a +b"
    )
    assert v._where({"op": "or", "terms": ["a"]})[0].startswith("SEARCH_FIELDS(['title', 'text']")
    script, params = b._script(
        [
            b._doc({"id": "1", "share": 3, "title": "T", "text": "it's; x"}),
            b._doc({"id": "2", "share": 4, "title": "", "text": "y"}),
        ]
    )
    assert script.splitlines()[0] == "BEGIN;" and script.splitlines()[-1] == "COMMIT;" and len(script.splitlines()) == 4
    assert "INSERT INTO docs SET id = :id_0, share = :share_0, contents = :contents_0, tokens = :tokens_0;" in script
    assert params["contents_0"] == "T\nit's; x" and params["tokens_0"] == "t it s x" and params["id_1"] == "2"


def test_arcadedb_server_phrase_is_decided_by_the_probe_on_the_pinned_image():
    e = te.ENGINES["arcadedb_server"](config="aligned")
    e._phrase = {"form": "F", "returned": ["ab", "ba"], "in_order_only": False}
    with pytest.raises(NotImplementedError, match=r"tried on the pinned image.*\['ab', 'ba'\]"):
        e.q_phrase({"op": "phrase", "terms": ["a", "b"], "k": 10})
    with pytest.raises(NotImplementedError):
        e.count_hits({"op": "phrase", "terms": ["a", "b"]})
    e._phrase = {"form": "F", "returned": ["ab"], "in_order_only": True}
    seen = []
    e._rows = lambda sql, *p: seen.append((sql, p)) or [{"id": "7"}]
    assert e.q_phrase({"op": "phrase", "terms": ["a", "b"], "k": 10}) == {"ids": ["7"], "total": None} and seen[0][
        1
    ] == ('"a b"',)
    # the embedded class keeps its own verdict, the documented one before v26.12.1
    with pytest.raises(NotImplementedError, match="26.12.1"):
        te.TextArcadeDB(cpus="0", mem_gb=1).q_phrase({"op": "phrase", "terms": ["a", "b"], "k": 10})


def test_humemdb_text_class_uses_the_public_api_and_fts5_forms():
    c = te.ENGINES["humemdb"]
    assert (
        c.OWN_JOB
        and c.klass == "in-process"
        and c.DESIGN_ROW is None
        and c.EXTRA_DEPS == ["humemdb==0.2.0"]
        and "humemdb" not in te.STUBS
    )
    e, v = c(config="aligned"), c(config="vendor", durability="strict")
    assert e.expected_settings() == {"journal_mode": "WAL", "synchronous": "NORMAL"} and v.expected_settings() == {
        "journal_mode": "WAL",
        "synchronous": "FULL",
    }
    assert e.class_flag() is None and bc.has_check_cell(None) and e.durability_fields()["durability_design_row"] is None
    assert (
        e._match({"op": "or", "terms": ["a", "b"]}) == '"a" OR "b"'
        and e._match({"op": "and", "terms": ["a", "b"]}) == '"a" AND "b"'
    )
    assert (
        e._match({"op": "phrase", "terms": ["a", "b"]}) == '"a b"'
        and e._match({"op": "prefix", "terms": ["abc"]}) == '"abc" *'
    )
    text, params = e._call({"op": "or", "terms": ["a"], "filter": {"share_lt": 10}})
    assert text == "CALL db.index.fulltext.queryNodes('ft', $q) YIELD node, score WHERE node.share < $s" and params == {
        "q": '"a"',
        "s": 10,
    }
    # the aligned configuration writes the lane's tokens with non-ASCII characters encoded, and queries carry the same encoding
    row = e.prepare_rows([("d1", 7, "T", "Caf\u00e9 au lait")], "")[0]
    assert row[3] == "t cafqze9zq au lait" and e._match({"op": "or", "terms": ["caf\u00e9"]}) == '"cafqze9zq"'
    assert (
        v.prepare_rows([("d1", 7, "T", "x")], "")[0] == ("d1", 7, "T", "x")
        and v._match({"op": "or", "terms": ["caf\u00e9"]}) == '"caf\u00e9"'
    )
    with pytest.raises(NotImplementedError, match="k1 1.2 and b 0.75 are fixed"):
        e.cap_bm25_params()
    assert "unicode61" in e.ANALYZER["aligned"]["analyzer"] and "fixed" in e.ANALYZER["aligned"]["bm25"]


def test_neo4j_is_a_served_class_flagged_stricter_and_builds_lucene_queries():
    assert (
        "neo4j" in te.ENGINES
        and "neo4j" not in te.STUBS
        and te.TextNeo4j.klass == "served"
        and te.TextNeo4j.DESIGN_ROW == "neo4j"
    )
    assert te.TextNeo4j.IMAGE.startswith("neo4j@sha256:") and te.data.ENGINE_DESIGN_ROW["neo4j"] == "neo4j"
    e, v = te.TextNeo4j(config="aligned"), te.TextNeo4j(config="vendor")
    assert e.class_flag() == "stricter" and not bc.has_check_cell("neo4j")
    assert (
        e._lucene({"op": "or", "terms": ["a", "b"]}) == "a b"
        and e._lucene({"op": "and", "terms": ["a", "b"]}) == "+a +b"
    )
    assert (
        e._lucene({"op": "phrase", "terms": ["a", "b"]}) == '"a b"'
        and e._lucene({"op": "prefix", "terms": ["abc"]}) == "abc*"
    )
    assert (
        "`fulltext.analyzer`: 'whitespace'" in e._index_ddl()
        and "[d.title, d.text]" in v._index_ddl()
        and "'english'" in v._index_ddl()
        and "eventually_consistent`: false" in e._index_ddl()
    )
    assert e.prepare_rows([("d1", 7, "T", "Hello, World")], "")[0] == {
        "id": "d1",
        "share": 7,
        "contents": "T\nHello, World",
        "tokens": "t hello world",
    }
    assert v.prepare_rows([("d1", 7, "T", "x")], "")[0]["title"] == "T"
    assert (
        "docid: r.id, share: r.share, tokens: r.tokens" not in e._create()
        and "contents: r.contents, tokens: r.tokens" in e._create()
    )
    call, params = e._call({"op": "and", "terms": ["a", "b"]}, 10)
    assert call.startswith("CALL db.index.fulltext.queryNodes('ft', $q, {limit: 10})") and params == {"q": "+a +b"}
    assert e._top({"op": "or", "terms": [], "k": 10}, 10) == {"ids": [], "total": None}
    assert te.TextNeo4j.durability_readback is not te.TextMixin.durability_readback


def test_arangodb_class_runs_arangosearch_with_explicit_bm25_and_waitforsync_as_the_class():
    b, s = te.TextArango(durability="bounded"), te.TextArango(durability="strict")
    assert (
        b.klass == "served"
        and b.DESIGN_ROW == "arangodb"
        and b.class_flag() is None
        and "arangodb" not in te.STUBS
        and "arangodb" in te.ENGINES
    )
    assert b.expected_settings() == {"waitForSync": False, "rocksdb.sync-interval": 100} and s.expected_settings() == {
        "waitForSync": True,
        "rocksdb.sync-interval": 100,
    }
    assert (
        b.IMAGE.startswith("arangodb@sha256:")
        and b.analyzer == "aligned"
        and te.TextArango(config="vendor").analyzer == "text_en"
    )
    assert (
        b.ANALYZER["aligned"]["analyzer"].startswith("rewrite:")
        and "BM25(d, 1.2, 0.75)" in b.ANALYZER["vendor"]["bm25"]
    )
    doc = b._doc("d1", 7, "A_b", "3.5 Cats")
    assert doc == {"docid": "d1", "share": 7, "contents": "A_b\n3.5 Cats", "tokens": "a b 3 5 cats"}
    assert te.TextArango(config="vendor")._doc("d1", 7, "T", "x") == {
        "docid": "d1",
        "share": 7,
        "title": "T",
        "text": "x",
    }


def test_arangosearch_queries_are_one_aql_statement_per_class_with_k1_and_b_given():
    b = te.TextArango()
    calls = []
    b.aql = lambda q, **bind: calls.append((q, bind)) or ["d1"]
    assert b.q_or({"op": "or", "terms": ["a", "b"], "k": 5})["ids"] == ["d1"]
    q, bind = calls[-1]
    assert q == (
        'FOR d IN docs_view SEARCH ANALYZER(d.tokens IN @terms, "aligned") LET s = BM25(d, 1.2, 0.75) SORT s DESC, d.docid LIMIT 5 RETURN d.docid'
    ) and bind == {"terms": ["a", "b"]}
    b.q_and({"op": "and", "terms": ["a", "b"], "k": 5, "filter": {"share_lt": 10}})
    q, bind = calls[-1]
    assert (
        "(d.tokens == @t0) AND (d.tokens == @t1)" in q
        and " FILTER d.share < @share_lt LET s" in q
        and bind == {"t0": "a", "t1": "b", "share_lt": 10}
    )
    b.q_phrase({"op": "phrase", "terms": ["a", "b"], "k": 5})
    assert "PHRASE(d.tokens, @terms)" in calls[-1][0]
    b.q_prefix({"op": "prefix", "terms": ["ab"], "k": 5})
    assert "STARTS_WITH(d.tokens, @t0)" in calls[-1][0]
    b.aql = lambda q, **bind: calls.append((q, bind)) or [3]
    assert b.count_hits({"op": "or", "terms": ["a"], "k": 5}) == 3 and "COLLECT WITH COUNT INTO n" in calls[-1][0]
    v = te.TextArango(config="vendor")
    v.aql = lambda q, **bind: calls.append((q, bind)) or []
    v.q_and({"op": "and", "terms": ["a"], "k": 5})
    assert "(d.title == @t0 OR d.text == @t0)" in calls[-1][0] and '"text_en"' in calls[-1][0]
    assert b.q_or({"op": "or", "terms": [], "k": 5}) == {"ids": [], "total": None}


def test_arangodb_vector_side_is_the_vector_index_at_the_smallest_nprobe_that_reaches_the_target_and_the_exact_scan_is_a_diagnostic():
    import numpy as np

    b = te.TextArango()
    assert b.SERVER_FLAGS == ("--vector-index", "true") and b.VECTOR_TARGET == 0.95 and b.VECTOR_K == 10
    assert b.ladder(1000)[:3] == [10, 12, 16] and b.ladder(1000)[-1] == 1000
    assert b.ladder(40) == [10, 12, 16, 20, 24, 32, 40] and b.ladder(5) == [5]
    calls = []
    b.aql = lambda text, **bind: calls.append((text, bind)) or ["d1"]
    b.nprobe = 16
    assert b.vector_top([1.0, 0.0], 60) == ["d1"]
    q, bind = calls[-1]
    assert (
        "APPROX_NEAR_COSINE(d.vec, @q, {nProbe: @np})" in q
        and "COSINE_SIMILARITY" not in q
        and bind == {"q": [1.0, 0.0], "np": 16, "k": 60}
    )
    b.vector_top_exact([1.0, 0.0], 60)
    assert "COSINE_SIMILARITY(d.vec, @q)" in calls[-1][0] and "nProbe" not in calls[-1][0]
    # calibration: the first ladder value whose recall reaches the target, from the bottom up, against the exact top 10
    rng = np.random.default_rng(1)
    b.vec_ids = [f"d{i}" for i in range(50)]
    b.vec_matrix = rng.normal(size=(50, 4)).astype("float32")
    b.qvecs = rng.normal(size=(6, 4)).astype("float32")
    b.nlists = 40
    want = b.exact_top(list(b.qvecs), 10)
    seen = []

    def fake_top(q, k):
        i = [j for j, v in enumerate(b.qvecs) if (v == q).all()][0]
        seen.append(b.nprobe)
        return want[i] if b.nprobe >= 24 else want[i][:5] + ["x"] * 5

    b.vector_top = fake_top
    b.calibrate_nprobe()
    assert (
        b.nprobe == 24
        and b.vector_recall == 1.0
        and b.vector_outcome == "reached"
        and [t[0] for t in b.vector_tried] == [10, 12, 16, 20, 24]
    )
    assert b.run_stats()["arangodb_nprobe"] == 24 and b.run_stats()["arangodb_vector_target"] == 0.95


def test_mongodb_text_is_a_real_class_that_builds_the_operators_of_the_page():
    assert (
        "mongodb_text" in te.ENGINES
        and "mongodb_text" not in te.STUBS
        and te.ENGINES["mongodb_text"].klass == "served"
        and te.ENGINES["mongodb_text"].DESIGN_ROW == "mongodb"
    )
    e = te.ENGINES["mongodb_text"]()
    f = e._filter({"op": "and", "terms": ["a", "b"], "k": 5, "filter": {"share_lt": 7}})
    assert f["$text"]["$search"] == '"a" "b"' and f["$text"]["$diacriticSensitive"] is True and f["share"] == {"$lt": 7}
    assert (
        e._search_text({"op": "phrase", "terms": ["a", "b"]}) == '"a b"'
        and e._search_text({"op": "or", "terms": ["a", "b"]}) == "a b"
    )
    with pytest.raises(NotImplementedError):
        e.cap_bm25_params()


def test_mongodb_search_is_a_real_class_that_builds_the_operators_of_the_search_pages():
    cls = te.ENGINES["mongodb_search"]
    assert (
        "mongodb_search" not in te.STUBS
        and cls.klass == "served"
        and cls.DESIGN_ROW == "mongodb"
        and cls.BUILD == ("dbbench:mongo-search", "experiments/Dockerfile.mongosearch")
    )
    e = cls()
    e.config = "aligned"
    assert e._clauses({"op": "phrase", "terms": ["a", "b"]}) == [{"phrase": {"query": "a b", "path": "contents"}}]
    assert e._clauses({"op": "and", "terms": ["a", "b"]}) == [
        {"text": {"query": "a", "path": "contents"}},
        {"text": {"query": "b", "path": "contents"}},
    ]
    assert e._clauses({"op": "prefix", "terms": ["abc"]}) == [
        {"wildcard": {"query": "abc*", "path": "contents", "allowAnalyzedField": True}}
    ]
    assert e._operator({"op": "or", "terms": ["a", "b"]}) == {"text": {"query": ["a", "b"], "path": "contents"}}
    assert e._operator({"op": "filtered", "terms": ["a"], "filter": {"share_lt": 7}}) == {
        "compound": {
            "must": [{"text": {"query": "a", "path": "contents"}}],
            "filter": [{"range": {"path": "share", "lt": 7}}],
        }
    }
    d = e._definition()
    assert (
        d["analyzers"][0]["tokenizer"]["type"] == "regexCaptureGroup"
        and d["mappings"]["fields"]["contents"]["analyzer"] == "aligned"
        and d["mappings"]["fields"]["share"] == {"type": "number"}
    )
    e.config = "vendor"
    assert (
        e._clauses({"op": "or", "terms": ["a"]}) == [{"text": {"query": "a", "path": ["title", "text"]}}]
        and "analyzers" not in e._definition()
    )


def test_t08_of_an_engine_with_an_approximate_index_passes_on_recall_and_an_exact_engine_on_equality():
    import text_search_cells as tc

    ids = ["a", "b", "c", "d"]
    matrix = [[1.0, 0.0], [0.9, 0.1], [0.0, 1.0], [-1.0, 0.0]]
    binds = [{"qid": "q1", "qvec": 0, "pool": 2}]
    q = [[1.0, 0.0]]

    class Exact:
        def vector_top(self, qv, k):
            return ["a", "b"]

    class Approx:
        VECTOR_TARGET = 0.95

        def __init__(self, got):
            self.got = got

        def vector_top(self, qv, k):
            return self.got

    assert tc.check_vectors(Exact(), binds, q, ids, matrix, 5)[0] is True
    e = Approx(["a", "c"])
    assert (
        tc.check_vectors(Exact.__new__(Exact), binds, q, ids, matrix, 5)[0]
        and tc.check_vectors(e, binds, q, ids, matrix, 5)[0] is False
        and e.sample_recall == 0.5
    )
    e = Approx(["a", "b"])
    assert tc.check_vectors(e, binds, q, ids, matrix, 5) == (True, "") and e.sample_recall == 1.0
