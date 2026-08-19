# Code Comment Policy

모든 신규·의미 변경 production 함수는 주석 필요 여부를 빠짐없이 검토한다.

- DAG factory, TaskFlow task, sensor, branch, client public 함수와 reusable module 경계에는 역할 중심의 한국어 docstring을 남긴다.
- private 함수도 retry, idempotency, pagination, trigger rule, skip propagation, dynamic mapping, XCom, Pool, timeout, 외부 API 계약을 담으면 한국어 docstring 또는 가까운 이유 주석을 남긴다.
- 주석은 함수가 왜 존재하는지, 어떤 입력·상태 계약을 보존하는지, 실패와 부작용이 무엇인지 설명한다.
- 함수 본문을 한국어로 다시 읽어주는 주석은 작성하지 않는다.
- 단순 getter, 한 줄 위임, 이름만으로 책임과 부작용이 분명한 helper는 생략할 수 있다.
- 구현 완료 전 변경된 production 함수 목록을 기준으로 누락과 오래된 주석을 확인하고, 생략은 self-audit에서 자명함의 근거를 남긴다.
