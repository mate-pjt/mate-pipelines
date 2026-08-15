## 문제와 목표

- 왜 지금 필요한가:
- 사용자·도메인 결과:

## PR slice 계약

- Linear child:
- Parent:
- `done_when`:
- 단독 merge가 안전한 이유:

## 결정

- 도메인 불변식:
- 구현 선택:
- 대안과 tradeoff:

## 범위

- 주요 변경:
- `non_goals` / 후속 child:

## 위험과 영향

| 영역                    | 영향과 확인 근거 |
| ----------------------- | ---------------- |
| API·repo 간 계약        |                  |
| DB·migration·rollback   |                  |
| 권한·보안·개인정보      |                  |
| 외부 API·재처리·멱등성  |                  |
| 데이터 손상·조용한 실패 |                  |

## Review findings

| Finding | 반영 / 거절 | 근거 | 검증 evidence |
| ------- | ----------- | ---- | ------------- |
|         |             |      |               |

## Validation evidence

| 단계              | 명령 또는 시나리오 | 결과 |
| ----------------- | ------------------ | ---- |
| Implement focused |                    |      |
| Test matrix       |                    |      |
| Review            |                    |      |
| Inspect full QC   |                    |      |
| PR CI             |                    |      |

## Execution signals

- `test_pass`:
- `scope_violation`:
- `human_intervention_count`:
- `time_to_pass`:

## Rollback

-

## Linear

Fixes MAT-child

Refs MAT-parent
