# Code Comment Policy

모든 신규·의미 변경 production 함수는 주석 필요 여부를 빠짐없이 검토한다.

- DAG factory, TaskFlow task, sensor, branch, client public 함수와 reusable module 경계에는 역할 중심의 한국어 docstring을 남긴다.
- private 함수도 retry, idempotency, pagination, trigger rule, skip propagation, dynamic mapping, XCom, Pool, timeout, 외부 API 계약을 담으면 한국어 docstring 또는 가까운 이유 주석을 남긴다.
- 주석은 함수가 왜 존재하는지, 어떤 입력·상태 계약을 보존하는지, 실패와 부작용이 무엇인지 설명한다.
- 주석은 정확한 DAG·task·함수 이름을 모르는 사람도 이해할 수 있도록 실제 입력, 핵심 판단, 만들어지는 결과를 평이한 한국어로 설명한다.
- `dynamic mapping`, `trigger rule`, `XCom`, `sensor`처럼 Airflow 구현 용어만 이어 붙여 책임을 설명하지 않는다. 용어가 필요하면 먼저 운영·도메인 뜻을 풀어 쓰고 괄호 안에 정확한 코드 이름을 덧붙인다.
- 분기, pagination, 중복 방지, 재시도, 완료 판정처럼 실행 결과를 바꾸는 로직은 "어떤 값·상태를 받아 → 무엇을 기준으로 판단해 → 어떤 task·Backend 요청·완료 상태를 만든다"가 드러나게 쓴다.
- 함수 본문을 한국어로 다시 읽어주는 주석은 작성하지 않는다.
- 단순 getter, 한 줄 위임, 이름만으로 책임과 부작용이 분명한 helper는 생략할 수 있다.
- 구현 완료 전 변경된 production 함수 목록을 기준으로 누락과 오래된 주석을 확인하고, 생략은 self-audit에서 자명함의 근거를 남긴다.
