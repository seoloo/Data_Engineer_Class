# ==============================================================================
#  파트 2 · STEP 07  FastAPI 첫 앱 — 주소 하나에 함수 하나
#  C:\mlcamp\answer\p2_s07_fastapi.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다. STEP 07 부터는 터미널 ② (uvicorn) 도.
#  정답 파일입니다. 먼저 lab 파일에 혼자 써 본 다음에 여십시오.
#  '# ── 결과' 아래 주석은 작성 환경에서 실제로 실행한 출력입니다. (run 번호 · 시각 · ms 는 PC 마다 다릅니다)
# ==============================================================================

# %% [준비] 실행만 하세요 — 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os, json
os.chdir(r"C:\mlcamp")
import requests
API = "http://127.0.0.1:8000"                       # 터미널 ② 에서 켠 FastAPI 서버
print("API 주소:", API)
# ── 결과 ──
# API 주소: http://127.0.0.1:8000


# %% [07-1] serving\app.py 에 /health 주소 하나만 있는 앱을 만들고, 터미널 ② 에서 uvicorn 으로 켜십시오. 셀에서 /health 를 불러 상태 번호와 답을
#    찍으십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 터미널 ②: .\.venv\Scripts\python.exe -m uvicorn serving.app:app --port 8000 --reload
r = requests.get(f"{API}/health")
print(r.status_code, r.json())
# ── 결과 ──
# 200 {'status': 'ok'}
# → 200 {'status': 'ok'}. serving.app:app 은 "serving 폴더의 app.py 안에 있는 app 이라는 변수" 입니다. 터미널 ② 에는 요청이 올
#   때마다 GET /health HTTP/1.1 200 OK 한 줄이 찍힙니다 — 서버 쪽 기록입니다.


# %% [07-2] app.py 에 /add 를 더하십시오. 주소 뒤에 a · b 두 정수를 받아 합을 돌려줍니다. 저장한 뒤 셀에서 a=3, b=4 로 불러 보십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
r = requests.get(f"{API}/add", params={"a": 3, "b": 4})
print(r.url)
print(r.json())
# ── 결과 ──
# http://127.0.0.1:8000/add?a=3&b=4
# {'a': 3, 'b': 4, 'sum': 7}
# → params 사전이 주소 뒤의 ?a=3&b=4 로 바뀝니다(r.url). 주소로 오는 값은 원래 모두 글자인데, 함수에 a: int 라고 적어 두었기 때문에 FastAPI 가
#   정수로 바꿔서 넣어 줍니다 — 그래서 sum 이 "34" 가 아니라 7.


# %% [07-3] 일부러 틀려 보십시오. a 에 three 라는 글자를 넣어 /add 를 불러 보십시오. 상태 번호와 답(detail)을 찍으십시오.
r = requests.get(f"{API}/add", params={"a": "three", "b": 4})
print(r.status_code)
print(json.dumps(r.json(), ensure_ascii=False, indent=1))
# ── 결과 ──
# 422
# {
#  "detail": [
#   {
#    "type": "int_parsing",
#    "loc": [
#     "query",
#     "a"
#    ],
#    "msg": "Input should be a valid integer, unable to parse string as an integer",
#    "input": "three"
#   }
#  ]
# }
# → 422 Unprocessable Content. detail 안에 어디가(loc: query · a) 왜(정수가 아니다) 틀렸는지가 적혀 옵니다. 우리 함수는 실행되지도 않았습니다
#   — 문 앞에서 돌려보낸 것입니다. 파트 1 에서 손으로 하던 "빠진 칸 · 이상한 값 막기" 를 FastAPI 가 해 줍니다.


# %% [07-4] app.py 에 /hello/{name} 을 더하십시오. 주소 안의 이름과, 주소 뒤의 times(없으면 1)를 받아 인사를 times 번 이어 붙여 돌려줍니다. 민지 ·
#    2번으로 불러 보십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
print(requests.get(f"{API}/hello/민지").json())
print(requests.get(f"{API}/hello/민지", params={"times": 2}).json())
# ── 결과 ──
# {'message': '안녕, 민지!'}
# {'message': '안녕, 민지! 안녕, 민지!'}
# → 주소 안의 조각({name})은 꼭 있어야 하고, 기본값이 있는 times 는 없어도 됩니다. 한글 이름도 requests 가 알아서 주소용 글자로 바꿔 보냅니다.


# %% [07-5] app.py 에 본문(JSON)으로 상품을 받는 POST /echo 를 더하십시오. 상품 모양 Item 은 이름(글자) · 값(실수) · 개수(정수, 없으면 1). 받은 상품과
#    합계를 돌려줍니다. 커피 4,500원 2개를 보내 보십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
r = requests.post(f"{API}/echo", json={"name": "커피", "price": 4500, "qty": 2})
print(r.status_code, r.json())
# ── 결과 ──
# 200 {'received': {'name': '커피', 'price': 4500.0, 'qty': 2}, 'total': 9000.0}
# → 200 · total 9000.0. json= 으로 보낸 사전이 본문이 되고, FastAPI 가 Item 모양에 맞는지 검사한 뒤 item 변수로 넣어 줍니다. STEP 08 의
#   거래 30칸이 바로 이 방식입니다 — Item 대신 Transaction.


# %% [07-6] 일부러 틀려 보십시오. 값(price) 없이 상품을 보내 보십시오. 어느 칸이 빠졌다고 하는지 찍으십시오.
r = requests.post(f"{API}/echo", json={"name": "커피"})
print(r.status_code)
for d in r.json()["detail"]:
    print(d["loc"], d["msg"])
# ── 결과 ──
# 422
# ['body', 'price'] Field required
# → 422 · ['body', 'price'] Field required. loc 의 첫 칸이 body(본문)이고 둘째 칸이 빠진 이름입니다. 요청을 보낸 쪽이 이 메시지만 보고
#   무엇을 고칠지 알 수 있습니다.


# %% [07-7] FastAPI 가 만든 메뉴판(/openapi.json)을 받아, 주소와 방식(GET · POST)을 전부 찍으십시오. 없는 주소 /menu 도 불러 보십시오.
spec = requests.get(f"{API}/openapi.json").json()
for path, ops in spec["paths"].items():
    print(path, list(ops))
r = requests.get(f"{API}/menu")
print("/menu →", r.status_code, r.json())
# ── 결과 ──
# /health ['get']
# /add ['get']
# /hello/{name} ['get']
# /echo ['post']
# /menu → 404 {'detail': 'Not Found'}
# → 우리가 만든 주소 넷이 다 있습니다. 이 메뉴판은 코드에서 자동으로 만들어지므로 코드와 늘 같습니다. 없는 주소는 404 Not Found.


# %% [07-8] 브라우저에서 시험하십시오. localhost:8000/docs → POST /echo 를 펼쳐 → Try it out → 본문을 고쳐 → Execute → 아래 Response
#    body 를 보십시오.
#    ▶ 브라우저에서 합니다 (코드 없음)
# → 코드를 한 줄도 안 쓰고 API 를 시험할 수 있는 화면(Swagger UI)입니다. 07-7 의 메뉴판으로 만들어집니다. 단위 프로젝트 평가 기준의
#   "Swagger(OpenAPI) 문서가 자동 생성되는가" 가 바로 이 화면입니다. 팀원 · 프론트엔드 개발자에게 이 주소만 알려 주면 됩니다.
