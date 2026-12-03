# 화면 증거

pipeline PR도 사용자가 확인할 증거를 남긴다. pstack의 Prove It Works를 Mate에서 지키는 방법이다.

## 흐름

1. **실행.** 로컬 Airflow(docker compose)에서 변경한 DAG를 합성 입력으로 실행한다. 실제 키·토큰·원문 payload는 쓰지 않는다.
2. **캡처.** Airflow 화면(DAG graph, task 상태)이나 task 로그를 캡처한다. Backend 호출은 요청·응답 요약을 함께 남긴다.
3. **확인.** 캡처를 직접 열어 기대한 task 상태와 로그가 보이는지 확인한다.
4. **업로드.** `.agents/bin/evidence-upload <key> <파일...>`. 출력되는 `경로, sha256, 링크`를 manifest와 댓글에 쓴다. 폴더는 링크가 있는 누구나 볼 수 있으므로 합성 데이터 화면만 올린다.
5. **설명.** 해당 Plane 이슈에 댓글로 시나리오, 기대 → 실제 결과, 근거, Drive 링크를 남긴다. 파일은 첨부하지 않는다.
6. **manifest.** `.agents/local/pr-evidence/<key>.json`(git 추적 안 함)을 commit 직전 상태로 만든다. `.agents/bin/workflow guard commit`이 검사한다.
7. **PR.** 본문 `## 화면 증거`에 Plane 댓글 링크와 Drive 링크를 넣는다.

실행 결과를 보여 줄 수 없는 변경이면 `mode: unavailable`로 사유와 대체 검증을 남기고 PR 본문에 화면 미검증을 밝힌다. 하네스·문서 변경은 `unavailable`이 기본이다.

## 도구 준비 (mate-dev에 한 번)

- `rclone`(`~/.local/bin`)과 Drive remote `mate-evidence:`(scope `drive.file`).

## manifest

```json
{
  "issue": "<key>", "head": "<git HEAD>", "subject_sha256": "<.agents/bin/pr-evidence.py의 subject_digest>",
  "mode": "ui", "environment": "...", "captured_at": "<ISO-8601>", "scenario": "...", "limitations": "...",
  "artifacts": [{"path": "<로컬 절대경로>", "sha256": "...", "url": "<Drive 링크>"}]
}
```

`unavailable`이면 `artifacts` 대신 `unavailable_reason`과 `alternative_validation`(command, result, log_path, sha256)을 쓴다.
