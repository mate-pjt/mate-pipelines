# 공공데이터 API 명세

이 폴더는 Mate 데이터 파이프라인이 참조하는 공공데이터포털 API 명세를 보관한다.
나라장터 입찰공고 API처럼 수집 대상이 직접 나라장터인 문서는 `docs/reference/nara`에 두고,
행정구역, 표준코드처럼 보조 기준 데이터를 만드는 문서는 이 폴더에 둔다.

## 행정안전부 행정표준코드 법정동코드

- 문서: `행정안전부_행정표준코드_법정동코드.docx`
- 공공데이터포털명: `행정안전부_행정표준코드_법정동코드`
- 서비스 URL: `http://apis.data.go.kr/1741000/StanReginCd`
- 조회 operation: `getStanReginCdList`
- 요청 URL: `http://apis.data.go.kr/1741000/StanReginCd/getStanReginCdList`
- 인증: `ServiceKey`
- 주요 요청 파라미터: `pageNo`, `numOfRows`, `type`, `locatadd_nm`
- 주요 응답 필드: `region_cd`, `sido_cd`, `sgg_cd`, `umd_cd`, `ri_cd`, `locatadd_nm`, `locathigh_cd`, `locallow_nm`, `adpt_de`

### Mate에서 쓰는 이유

참가가능지역 API는 현재 명세와 샘플 기준으로 지역 코드를 주지 않고 `prtcptPsblRgnNm` 같은 지역명만 준다.
그래서 Mate는 행정안전부 법정동코드 API를 기준으로 `regions` 마스터 데이터를 먼저 만들고,
나라장터 참가가능지역 원문 지역명을 이 마스터에 매핑한다.

1차 범위에서는 `시도`와 `시군구`까지만 사용한다. 읍면동/리는 추천 필터와 공고 목록 UX에 비해 너무 상세하므로 후순위로 둔다.

### 구현 시 참고할 점

- 애플리케이션 런타임에서 매번 이 API를 호출하지 않는다.
- 파이프라인이나 seed 스크립트가 공식 데이터를 수집해서 `regions` 마스터를 만든다.
- `region_cd`는 공식 코드로 저장한다.
- `locatadd_nm`은 전체 지역명, `locallow_nm`은 최하위 지역명으로 볼 수 있다.
- `locathigh_cd`는 계층 구조를 만들 때 상위 지역 코드로 활용한다.
- 현재와 과거의 공식 지역은 각각 `regions`에 저장하고, 과거 지역은 `is_active=false`로 구분한다.
- 같은 지역의 축약명과 별칭은 `region_names`에서 관리하고, 현재 지역 검색을 과거 지역까지 넓히는 관계는 별도 검색 매핑으로 관리한다.
