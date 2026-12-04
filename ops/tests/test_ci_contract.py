"""실제 workflow와 build 입력 검사기를 비민감 fixture로 실행한다. 게시·sudo는 호출하지 않는다."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

from ops.ci import runtime_context

ROOT = Path(__file__).resolve().parents[2]
# BaseLoader는 객체 생성 없이 문자열만 읽어 YAML 1.1의 on→boolean 변환을 피한다.
WORKFLOW = yaml.load((ROOT / ".github/workflows/ci.yml").read_text(), Loader=yaml.BaseLoader)  # noqa: S506
JOBS = WORKFLOW["jobs"]
GOOD_DIGEST = "sha256:" + "a" * 64
GOOD_IMAGE = "ghcr.io/mate-pjt/mate-pipelines@" + GOOD_DIGEST
WIRE_FIXTURE = "tests/fixtures/mat262-wire-contract.json"


def step(job: str, name: str) -> dict:
    return next(item for item in JOBS[job]["steps"] if item.get("name") == name)


def condition_allows(expression: str, values: dict[str, str]) -> bool:
    # 이 workflow의 단순 AND/equality 계약만 해석한다. eval이나 느슨한 문자열 검색은 쓰지 않는다.
    for clause in expression.split(" && "):
        match = re.fullmatch(r"([a-zA-Z_.]+) == '([^']*)'", clause)
        if match is None:
            raise AssertionError("Unexpected event condition syntax")
        key, expected = match.groups()
        if values.get(key, "").casefold() != expected.casefold():
            return False
    return True


class WorkflowContractTests(unittest.TestCase):
    def test_dockerignore_is_an_exact_file_allowlist_matching_build_inputs(self):
        rules = [
            line for line in (ROOT / ".dockerignore").read_text().splitlines() if line and not line.startswith("#")
        ]
        tracked = (
            runtime_context.git(ROOT, "ls-files", "--cached", "--others", "--exclude-standard", "-z")
            .decode()
            .split("\0")
        )
        expected = {"!" + name for name in tracked if runtime_context.allowed_input(name)}
        self.assertEqual(rules[0], "**")
        self.assertEqual(set(rules[1:]), expected)
        self.assertEqual(len(rules), len(expected) + 1)
        for rule in rules[1:]:
            self.assertNotRegex(rule, r"[*?\[\]]")
            self.assertFalse(rule.endswith("/"))
        # exact 파일 예외만 있으면 archive walker도 필요한 부모만 순회하고 .env를 포함하지 않는다.
        for excluded in [
            ".env",
            "components/mate_pipelines/.env",
            "components/mate_pipelines/private-key.pem",
            ".git/config",
        ]:
            self.assertNotIn("!" + excluded, rules)

    def test_actionlint_recognizes_only_the_dedicated_runner_label(self):
        configuration = yaml.safe_load((ROOT / "ops/ci/actionlint.yaml").read_text())
        self.assertEqual(configuration, {"self-hosted-runner": {"labels": ["mate-pipelines-deploy"]}})
        self.assertIn("-config-file ops/ci/actionlint.yaml", step("verify", "Validate workflow syntax")["run"])

    def test_events_include_all_pr_files_and_only_main_push(self):
        self.assertEqual(WORKFLOW["on"], {"pull_request": "", "push": {"branches": ["main"]}})
        self.assertEqual(set(JOBS), {"verify", "publish", "deploy"})

    def test_trusted_main_and_default_off_conditions(self):
        trusted = {
            "github.event_name": "push",
            "github.repository": "mate-pjt/mate-pipelines",
            "github.ref": "refs/heads/main",
            "vars.MATE_PIPELINES_DEPLOY_ENABLED": "true",
        }
        guarded = [
            JOBS["publish"],
            JOBS["deploy"],
            step("verify", "Freeze verified build inputs"),
            step("verify", "Upload verified build inputs"),
        ]
        for target in guarded:
            self.assertTrue(condition_allows(target["if"], trusted))
            for key, invalid_values in {
                "github.event_name": ["pull_request", "pull_request_target", "workflow_dispatch", "workflow_run"],
                "github.repository": ["other/mate-pipelines", "mate-pjt/fork"],
                "github.ref": ["refs/heads/dev", "refs/tags/main", "refs/pull/1/merge"],
            }.items():
                for invalid in invalid_values:
                    with self.subTest(key=key, value=invalid):
                        self.assertFalse(condition_allows(target["if"], trusted | {key: invalid}))
        for disabled in ["", "false", "0", "yes", " true "]:
            self.assertFalse(
                condition_allows(JOBS["deploy"]["if"], trusted | {"vars.MATE_PIPELINES_DEPLOY_ENABLED": disabled})
            )

    def test_permissions_failure_propagation_and_serialization(self):
        self.assertEqual(WORKFLOW["permissions"], {"contents": "read"})
        self.assertEqual(JOBS["publish"]["permissions"], {"contents": "read", "packages": "write"})
        self.assertEqual(JOBS["deploy"]["permissions"], {})
        self.assertEqual(JOBS["publish"]["needs"], "verify")
        self.assertEqual(JOBS["deploy"]["needs"], "publish")
        self.assertEqual(
            WORKFLOW["concurrency"], {"group": "mate-pipelines-ci-${{ github.ref }}", "cancel-in-progress": "false"}
        )
        self.assertEqual(
            JOBS["deploy"]["concurrency"], {"group": "mate-pipelines-shared-deploy", "cancel-in-progress": "false"}
        )
        for job in JOBS.values():
            self.assertNotIn("continue-on-error", job)
            for item in job["steps"]:
                self.assertNotIn("continue-on-error", item)
                if item.get("name") not in {"Freeze verified build inputs", "Upload verified build inputs"}:
                    self.assertNotIn("if", item)

    def test_actions_are_pinned_and_checkouts_are_exact_without_credentials(self):
        for job in JOBS.values():
            for item in job["steps"]:
                if "uses" in item:
                    self.assertRegex(item["uses"], r"^[a-zA-Z0-9/-]+@[0-9a-f]{40}$")
                if item.get("uses", "").startswith("actions/checkout@"):
                    self.assertEqual(item["with"], {"ref": "${{ github.sha }}", "persist-credentials": "false"})

    def test_verification_checks_actual_amd64_image_without_external_runtime_network(self):
        commands = "\\n".join(item.get("run", "") for item in JOBS["verify"]["steps"])
        for required in [
            "unittest discover -s ops/tests", "--require-hashes -r ops/requirements-ci.txt",
            "bash ops/ci/verify_image.sh",
            "--env-file /dev/null -f docker-compose.yaml config --quiet",
        ]:
            self.assertIn(required, commands)
        check = (ROOT / "ops/ci/verify_image.sh").read_text()
        for required in ["set -euo pipefail", "--platform linux/amd64", "--target verification",
                         "--target runtime", "--network none", "MATE_RUNTIME_IMAGE_QC=1",
                         "airflow db migrate", "python -m unittest discover", "--read-only",
                         "--cap-drop ALL", "test-token"]:
            self.assertIn(required, check)
        for forbidden in ["--volume", " -v ", "--env-file", "compose up", "unpause", "sudo"]:
            self.assertNotIn(forbidden, check)
        names = [item["name"] for item in JOBS["verify"]["steps"]]
        self.assertGreater(names.index("Freeze verified build inputs"), names.index("Validate workflow syntax"))
        self.assertGreater(
            names.index("Freeze verified build inputs"), names.index("Full unittest and DAG QC in immutable image")
        )

    def test_artifact_uses_id_and_preserves_hidden_dockerignore(self):
        upload = step("verify", "Upload verified build inputs")
        self.assertEqual(upload["with"]["include-hidden-files"], "true")
        self.assertEqual(upload["with"]["if-no-files-found"], "error")
        self.assertEqual(upload["with"]["path"], "${{ runner.temp }}/verified-runtime/")
        self.assertEqual(
            JOBS["verify"]["outputs"]["context_artifact_id"], "${{ steps.context-upload.outputs.artifact-id }}"
        )
        download = step("publish", "Download this verification artifact only")["with"]
        self.assertEqual(
            download,
            {
                "artifact-ids": "${{ needs.verify.outputs.context_artifact_id }}",
                "path": "${{ runner.temp }}/verified-runtime/",
                "merge-multiple": "true",
                "digest-mismatch": "error",
            },
        )
        validator = step("publish", "Validate source and exact build inputs")
        self.assertEqual(
            validator["env"],
            {
                "SOURCE_SHA": "${{ github.sha }}",
                "SOURCE_RUN_ID": "${{ github.run_id }}",
                "SOURCE_ATTEMPT": "${{ needs.verify.outputs.source_attempt }}",
            },
        )
        self.assertEqual(
            validator["run"], 'python3 ops/ci/runtime_context.py validate "${RUNNER_TEMP}/verified-runtime"'
        )
        names = [item["name"] for item in JOBS["publish"]["steps"]]
        self.assertLess(names.index(validator["name"]), names.index("Log in to GHCR"))
        self.assertLess(names.index(validator["name"]), names.index("Build and publish verified Airflow runtime"))

    def test_image_identity_and_output_are_bound_to_publisher(self):
        build = step("publish", "Build and publish verified Airflow runtime")
        self.assertEqual(build["id"], "image")
        inputs = build["with"]
        self.assertEqual(inputs["context"], "${{ runner.temp }}/verified-runtime/context")
        self.assertEqual(inputs["file"], "${{ runner.temp }}/verified-runtime/context/Dockerfile")
        self.assertEqual(inputs["platforms"], "linux/amd64")
        self.assertEqual(inputs["target"], "runtime")
        self.assertEqual((inputs["push"], inputs["load"]), ("true", "false"))
        self.assertEqual(
            inputs["tags"],
            "ghcr.io/mate-pjt/mate-pipelines:sha-${{ github.sha }}-${{ github.run_id }}-${{ github.run_attempt }}",
        )
        self.assertIn("org.opencontainers.image.revision=${{ github.sha }}", inputs["labels"])
        self.assertIn("org.opencontainers.image.source=https://github.com/mate-pjt/mate-pipelines", inputs["labels"])
        export = step("publish", "Export validated immutable reference")
        self.assertEqual(export["id"], "image-ref")
        self.assertEqual(export["env"], {"IMAGE_DIGEST": "${{ steps.image.outputs.digest }}"})
        self.assertEqual(JOBS["publish"]["outputs"], {"image_ref": "${{ steps.image-ref.outputs.image_ref }}"})

    def test_deploy_has_only_fixed_command_no_checkout_or_docker(self):
        self.assertEqual(JOBS["deploy"]["runs-on"], ["self-hosted", "linux", "x64", "mate-pipelines-deploy"])
        self.assertEqual(len(JOBS["deploy"]["steps"]), 1)
        deploy = JOBS["deploy"]["steps"][0]
        self.assertNotIn("uses", deploy)
        self.assertEqual(deploy["env"], {"IMAGE_REF": "${{ needs.publish.outputs.image_ref }}"})
        self.assertNotIn("${{", deploy["run"])
        self.assertNotIn("docker", deploy["run"])
        self.assertIn('exec sudo -n -- /usr/local/sbin/mate-deploy-pipelines "$IMAGE_REF"', deploy["run"])
        for document in ("docs/deployment.md", "implementation_plan.md"):
            self.assertIn("/usr/local/sbin/mate-deploy-pipelines", (ROOT / document).read_text())


class CommandContractTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="mate-pipelines-ci-test-")
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.calls = self.directory / "calls.jsonl"
        self.output = self.directory / "output"
        fake = self.directory / "sudo"
        fake.write_text(
            f"#!{sys.executable}\nimport json, os, sys\n"
            "with open(os.environ['CALLS'], 'a') as stream:\n"
            "    stream.write(json.dumps(sys.argv[1:]) + '\\n')\n"
            "sys.exit(int(os.environ.get('FAKE_EXIT', '0')))\n"
        )
        fake.chmod(0o700)

    def execute(self, command: str, **environment: str) -> subprocess.CompletedProcess:
        bash = shutil.which("bash")
        self.assertIsNotNone(bash)
        return subprocess.run(  # noqa: S603 -- workflow 원문을 격리 환경과 fake sudo로만 실행한다.
            [bash, "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", command],
            env={
                "PATH": str(self.directory) + os.pathsep + os.defpath,
                "CALLS": str(self.calls),
                "GITHUB_OUTPUT": str(self.output),
                **environment,
            },
            cwd=self.directory,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

    def test_publisher_exports_exact_digest(self):
        result = self.execute(step("publish", "Export validated immutable reference")["run"], IMAGE_DIGEST=GOOD_DIGEST)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.output.read_text(), f"image_ref={GOOD_IMAGE}\n")

    def test_publisher_rejects_invalid_or_injected_digest(self):
        for digest in [
            "",
            "latest",
            GOOD_DIGEST.upper(),
            GOOD_DIGEST + "\n",
            " " + GOOD_DIGEST,
            GOOD_DIGEST + ";echo injected",
            GOOD_DIGEST[:-1],
            GOOD_DIGEST + "0",
        ]:
            with self.subTest(digest=digest):
                result = self.execute(
                    step("publish", "Export validated immutable reference")["run"], IMAGE_DIGEST=digest
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.output.exists())

    def test_deploy_invokes_exactly_one_fixed_sudo_command(self):
        result = self.execute(JOBS["deploy"]["steps"][0]["run"], IMAGE_REF=GOOD_IMAGE)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            [json.loads(line) for line in self.calls.read_text().splitlines()],
            [["-n", "--", "/usr/local/sbin/mate-deploy-pipelines", GOOD_IMAGE]],
        )

    def test_deploy_preserves_failure_exit_code(self):
        result = self.execute(JOBS["deploy"]["steps"][0]["run"], IMAGE_REF=GOOD_IMAGE, FAKE_EXIT="37")
        self.assertEqual(result.returncode, 37)
        self.assertEqual(len(self.calls.read_text().splitlines()), 1)

    def test_deploy_rejects_tags_wrong_repo_and_shell_injection_without_sudo(self):
        for image in [
            "",
            "--help",
            "ghcr.io/mate-pjt/mate-pipelines:latest",
            GOOD_IMAGE.upper(),
            GOOD_IMAGE.replace("mate-pipelines@", "mate-backend@"),
            GOOD_IMAGE + "\n",
            GOOD_IMAGE + " ",
            GOOD_IMAGE + ";echo injected",
            GOOD_IMAGE + "$(echo injected)",
            GOOD_IMAGE + ":tag",
        ]:
            with self.subTest(image=image):
                result = self.execute(JOBS["deploy"]["steps"][0]["run"], IMAGE_REF=image)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.calls.exists())


class ImageVerificationCommandTests(unittest.TestCase):
    def test_each_failed_stage_stops_before_later_build_or_runtime_checks(self):
        # 실제 QC 스크립트를 실행하되 Docker만 대체해 모든 단계의 실패 전파를 확인한다.
        for failed_stage in range(1, 6):
            with self.subTest(stage=failed_stage), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                fake = root / "docker"
                fake.write_text(
                    f"#!{sys.executable}\nimport json, os, pathlib, sys\n"
                    "p = pathlib.Path(os.environ['CALLS'])\n"
                    "calls = p.read_text().splitlines() if p.exists() else []\n"
                    "calls.append(json.dumps(sys.argv[1:]))\n"
                    "p.write_text('\\n'.join(calls) + '\\n')\n"
                    "sys.exit(37 if len(calls) == int(os.environ['FAIL_AT']) else 0)\n"
                )
                fake.chmod(0o700)
                result = subprocess.run(  # noqa: S603 - 고정 인자만 쓰는 호출
                    [shutil.which("bash"), str(ROOT / "ops/ci/verify_image.sh")],
                    env={"PATH": str(root) + os.pathsep + os.defpath,
                         "CALLS": str(root / "calls"), "FAIL_AT": str(failed_stage)},
                    cwd=root, capture_output=True, text=True, timeout=20, check=False,
                )
                self.assertEqual(result.returncode, 37, result.stderr)
                self.assertEqual(len((root / "calls").read_text().splitlines()), failed_stage)


class ContextContractTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="mate-pipelines-context-test-")
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.repo = self.base / "repo"
        self.repo.mkdir()
        for name in runtime_context.REQUIRED_INPUTS:
            path = self.repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"synthetic fixture: {name}\n")
        runtime_context.git(self.repo, "init", "--quiet")
        runtime_context.git(self.repo, "add", ".")
        self.commit()
        self.source = {
            "SOURCE_SHA": runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip(),
            "SOURCE_RUN_ID": "123",
            "SOURCE_ATTEMPT": "1",
        }
        self.bundle = self.base / "bundle"

    def commit(self):
        # 실제 저장소가 아니라 테스트가 소유한 임시 저장소에만 fixture commit을 만든다.
        runtime_context.git(
            self.repo,
            "-c",
            "user.name=CI fixture",
            "-c",
            "user.email=ci@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "--no-verify",
            "-m",
            "fixture",
        )

    def prepare(self):
        runtime_context.prepare(self.repo, self.bundle, self.source)

    def validate(self):
        runtime_context.validate(self.repo, self.bundle, self.source)

    def test_round_trip_and_no_untracked_or_secret_context(self):
        for name in [
            ".env",
            "components/mate_pipelines/.env",
            "components/mate_pipelines/untracked.py",
            "certificate.pem",
        ]:
            (self.repo / name).write_text("synthetic-do-not-transfer")
        self.prepare()
        self.validate()
        actual = {
            path.relative_to(self.bundle / "context").as_posix()
            for path in (self.bundle / "context").rglob("*")
            if path.is_file()
        }
        self.assertEqual(actual, runtime_context.REQUIRED_INPUTS)
        self.assertTrue((self.bundle / "context/.dockerignore").is_file())

    def test_committed_environment_and_ops_files_are_excluded(self):
        for name in [".env", "components/mate_pipelines/.env", "notes.txt"]:
            (self.repo / name).write_text("synthetic-do-not-transfer")
        runtime_context.git(self.repo, "add", ".")
        self.commit()
        self.source["SOURCE_SHA"] = runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip()
        self.prepare()
        self.validate()
        self.assertFalse((self.bundle / "context/.env").exists())
        self.assertFalse((self.bundle / "context/components/mate_pipelines/.env").exists())

    def test_shared_wire_fixture_round_trip_preserves_exact_bytes(self):
        original = (ROOT / WIRE_FIXTURE).read_bytes()
        self.assertEqual(hashlib.sha256(original).hexdigest(),
                         "45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde")
        (self.repo / WIRE_FIXTURE).write_bytes(original)
        runtime_context.git(self.repo, "add", WIRE_FIXTURE)
        self.commit()
        self.source["SOURCE_SHA"] = runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip()
        self.prepare()
        self.validate()
        self.assertEqual((self.bundle / "context" / WIRE_FIXTURE).read_bytes(), original)
        saved = json.loads((self.bundle / "provenance.json").read_text())
        self.assertEqual(saved["files"][WIRE_FIXTURE], hashlib.sha256(original).hexdigest())
        self.assertEqual(set(saved["files"]), runtime_context.REQUIRED_INPUTS)

    def test_other_json_credentials_and_paths_remain_excluded_and_rejected(self):
        forbidden = [
            "tests/fixtures/unknown.json", "tests/fixtures/credentials.json", ".docker/config.json",
            "tests/fixtures/mat262-wire-contract.json.bak", "tests/mat262-wire-contract.json",
            "components/mate_pipelines/mat262-wire-contract.json", "tests/fixtures/token.pem",
            "tests/fixtures/.gitattributes", "tests/fixtures/../fixtures/mat262-wire-contract.json",
        ]
        for name in forbidden:
            self.assertFalse(runtime_context.allowed_input(name), name)
            if ".." not in Path(name).parts:
                path = self.repo / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("synthetic-do-not-transfer")
        runtime_context.git(self.repo, "add", ".")
        self.commit()
        self.source["SOURCE_SHA"] = runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip()
        self.prepare()
        self.validate()
        for name in forbidden:
            if ".." in Path(name).parts:
                continue
            with self.subTest(name=name):
                path = self.bundle / "context" / name
                self.assertFalse(path.exists())
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("synthetic-extra")
                with self.assertRaises(ValueError):
                    self.validate()
                path.unlink()
        self.validate()

    def test_transferred_wire_fixture_missing_or_tampered_is_rejected(self):
        self.prepare()
        path = self.bundle / "context" / WIRE_FIXTURE
        original = path.read_bytes()
        path.unlink()
        with self.assertRaises(ValueError):
            self.validate()
        path.write_bytes(original + b" ")
        with self.assertRaises(ValueError):
            self.validate()
        path.write_bytes(original)
        self.validate()

    def test_missing_committed_wire_fixture_blocks_bundle_creation(self):
        runtime_context.git(self.repo, "rm", "--quiet", WIRE_FIXTURE)
        self.commit()
        self.source["SOURCE_SHA"] = runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip()
        with self.assertRaises(ValueError):
            self.prepare()
        self.assertFalse(self.bundle.exists())

    def test_missing_or_malformed_source_identity_fails(self):
        self.assertEqual(runtime_context.identity(self.source), self.source)
        for key in self.source:
            for invalid in ["", "../value", "0", "value\n"]:
                with self.subTest(key=key, invalid=invalid), self.assertRaises(ValueError):
                    runtime_context.identity(self.source | {key: invalid})

    def test_changed_source_after_checks_is_rejected(self):
        (self.repo / "components/mate_pipelines/__init__.py").write_text("changed")
        with self.assertRaises(subprocess.CalledProcessError):
            self.prepare()
        self.assertFalse(self.bundle.exists())

    def test_wrong_checkout_sha_is_rejected(self):
        self.source["SOURCE_SHA"] = "0" * 40
        with self.assertRaises(ValueError):
            self.prepare()

    def test_wrong_run_or_attempt_is_rejected(self):
        self.prepare()
        for key in ["SOURCE_RUN_ID", "SOURCE_ATTEMPT"]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                runtime_context.validate(self.repo, self.bundle, self.source | {key: "999"})

    def test_transferred_file_tampering_is_rejected(self):
        self.prepare()
        (self.bundle / "context/Dockerfile").write_text("changed")
        with self.assertRaises(ValueError):
            self.validate()

    def test_extra_build_input_is_rejected(self):
        self.prepare()
        (self.bundle / "context/.env").write_text("synthetic-extra")
        with self.assertRaises(ValueError):
            self.validate()

    def test_missing_build_input_is_rejected(self):
        self.prepare()
        (self.bundle / "context/Dockerfile").unlink()
        with self.assertRaises(ValueError):
            self.validate()

    def test_symlink_file_and_directory_are_rejected(self):
        self.prepare()
        path = self.bundle / "context/Dockerfile"
        path.unlink()
        path.symlink_to(self.repo / "Dockerfile")
        with self.assertRaises(ValueError):
            self.validate()
        path.unlink()
        path.write_bytes((self.repo / "Dockerfile").read_bytes())
        (self.bundle / "linked-directory").symlink_to(self.repo, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.validate()

    def test_committed_symlink_is_rejected(self):
        path = self.repo / "components/mate_pipelines/__init__.py"
        path.unlink()
        path.symlink_to("../../README.md")
        runtime_context.git(self.repo, "add", ".")
        self.commit()
        self.source["SOURCE_SHA"] = runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip()
        with self.assertRaises(ValueError):
            self.prepare()

    def test_manifest_path_traversal_or_extra_fields_are_rejected(self):
        self.prepare()
        path = self.bundle / "provenance.json"
        original = json.loads(path.read_text())
        for saved in [original | {"extra": "value"}, original | {"files": {"../../escape": "0" * 64}}]:
            path.write_text(json.dumps(saved))
            with self.assertRaises(ValueError):
                self.validate()

    def test_duplicate_manifest_keys_are_rejected(self):
        self.prepare()
        (self.bundle / "provenance.json").write_text('{"source": {}, "source": {}}')
        with self.assertRaises(ValueError):
            self.validate()

    def test_reused_destination_is_rejected(self):
        self.prepare()
        with self.assertRaises(FileExistsError):
            self.prepare()

    def test_missing_required_committed_source_is_rejected(self):
        runtime_context.git(self.repo, "rm", "--quiet", "components/mate_pipelines/__init__.py")
        self.commit()
        self.source["SOURCE_SHA"] = runtime_context.git(self.repo, "rev-parse", "HEAD").decode().strip()
        with self.assertRaises(ValueError):
            self.prepare()

    def test_symlink_bundle_root_is_rejected(self):
        self.prepare()
        link = self.base / "linked-bundle"
        link.symlink_to(self.bundle, target_is_directory=True)
        with self.assertRaises(ValueError):
            runtime_context.validate(self.repo, link, self.source)

    def test_cli_failure_does_not_print_source_or_environment(self):
        result = subprocess.run(  # noqa: S603 -- 비민감 임시 저장소에서 실패 경로만 검사한다.
            [sys.executable, str(ROOT / "ops/ci/runtime_context.py"), "validate", str(self.bundle)],
            cwd=self.repo,
            env={"PATH": os.environ["PATH"], "SOURCE_SHA": "synthetic-private-value"},
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("synthetic-private-value", result.stdout + result.stderr)
        self.assertEqual(result.stderr.strip(), "Runtime context verification failed; publishing is blocked.")


if __name__ == "__main__":
    unittest.main()
