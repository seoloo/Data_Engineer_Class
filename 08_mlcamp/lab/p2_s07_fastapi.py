# ==============================================================================
#  파트 2 · STEP 07  FastAPI 첫 앱 — 주소 하나에 함수 하나
#  C:\mlcamp\lab\p2_s07_fastapi.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  터미널 ① (MLflow 서버) 이 켜져 있어야 합니다. STEP 07 부터는 터미널 ② (uvicorn) 도.
#  문제 아래 빈 줄에 직접 치십시오. 복사·붙여넣기 하지 않습니다.
# ==============================================================================

# %% [준비] 실행만 하세요 — 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os, json
os.chdir(r"C:\mlcamp")
import requests
API = "http://127.0.0.1:8000"                       # 터미널 ② 에서 켠 FastAPI 서버
print("API 주소:", API)


# %% [07-1] serving\app.py 에 /health 주소 하나만 있는 앱을 만들고, 터미널 ② 에서 uvicorn 으로 켜십시오. 셀에서 /health 를 불러 상태 번호와 답을
#    찍으십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
#    ▶ 터미널 ②: .\.venv\Scripts\python.exe -m uvicorn serving.app:app --port 8000 --reload
r = requests.get(f"{API}/add", params={"a": 3, "b": 4})
print(r.url)
print(r.json())




# %% [07-2] app.py 에 /add 를 더하십시오. 주소 뒤에 a · b 두 정수를 받아 합을 돌려줍니다. 저장한 뒤 셀에서 a=3, b=4 로 불러 보십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
r = requests.get(f"{API}/add", params={"a": 3, "b": 4})
print(r.url)
print(r.json())




# %% [07-3] 일부러 틀려 보십시오. a 에 three 라는 글자를 넣어 /add 를 불러 보십시오. 상태 번호와 답(detail)을 찍으십시오.





# %% [07-4] app.py 에 /hello/{name} 을 더하십시오. 주소 안의 이름과, 주소 뒤의 times(없으면 1)를 받아 인사를 times 번 이어 붙여 돌려줍니다. 민지 ·
#    2번으로 불러 보십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
print(requests.get(f"{API}/hello/호현").json())
print(requests.get(f"{API}/hello/호현", params={"times": 2}).json())
rr = requests.get(f"{API}/hello/호현", params={"times": 2})
print(rr.url)



# %% [07-5] app.py 에 본문(JSON)으로 상품을 받는 POST /echo 를 더하십시오. 
# 상품 모양 Item 은 이름(글자) · 값(실수) · 개수(정수, 없으면 1).  -> 스키마!!
# 받은 상품과 합계를 돌려줍니다. 커피 4,500원 2개를 보내 보십시오.
#    ▶ 편집기: serving\app.py 를 고치고 Ctrl+S (정답: answer\serving · answer\tests 의 같은 STEP 파일)
r = requests.post(f"{API}/echo", json={"name": "커피", "price": 4500, "qty": 2})
print(r.status_code, r.json())
print(r.url)




# %% [07-6] 일부러 틀려 보십시오. 값(price) 없이 상품을 보내 보십시오. 어느 칸이 빠졌다고 하는지 찍으십시오.





# %% [07-7] FastAPI 가 만든 메뉴판(/openapi.json)을 받아, 주소와 방식(GET · POST)을 전부 찍으십시오. 없는 주소 /menu 도 불러 보십시오.
spec = requests.get(f"{API}/openapi.json").json()
for path, ops in spec["paths"].items():
    print(path, list(ops))
r = requests.get(f"{API}/menu")
print("/menu →", r.status_code, r.json())




# %% [07-8] 브라우저에서 시험하십시오. localhost:8000/docs → POST /echo 를 펼쳐 → Try it out → 본문을 고쳐 → Execute → 아래 Response
#    body 를 보십시오.
#    ▶ 브라우저에서 합니다 (코드 없음)
