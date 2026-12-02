# ==============================================================================
#  STEP 13  과거로 미래를 맞힌다: lag 단서와 누수
#  C:\mlcamp\answer\s13_lag.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  정답 파일입니다. 먼저 lab 파일에 혼자 써 본 다음에 여십시오.
#  '# ── 결과' 아래 주석은 작성 환경에서 실제로 실행한 출력입니다. (걸린 초는 PC 마다 다릅니다)
# ==============================================================================

# %% [준비] 실행만 하세요. 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os
os.chdir(r"C:\mlcamp")
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
plt.rcParams["font.family"] = "Malgun Gothic"
plt.rcParams["axes.unicode_minus"] = False
sales = pd.read_csv("data/store-sales/train.csv", parse_dates=["date"])
daily = sales.groupby("date")["sales"].sum().asfreq("D", fill_value=0).reset_index()
print("날짜:", len(daily), "일")              # STEP 11 에서 만든 일별 매출 (크리스마스 0 포함)

daily["dow"] = daily["date"].dt.day_of_week
daily["month"] = daily["date"].dt.month
daily["day"] = daily["date"].dt.day
daily["year"] = daily["date"].dt.year
daily["lag7"] = daily["sales"].shift(7)
CAL = ["dow", "month", "day", "year"]
cut = pd.Timestamp("2017-07-01")
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
# ── 결과 ──
# 날짜: 1688 일


# %% [13-1] lag14(2주 전 매출)와 roll7(어제까지 7일 평균. shift(1) 다음 rolling(7).mean())을 만드십시오. 맨 앞은 빈칸이 생기니 빈칸 있는 줄을 버리고,
#    공부용 · 시험용으로 다시 자르십시오.
daily["lag14"] = daily["sales"].shift(14)
daily["roll7"] = daily["sales"].shift(1).rolling(7).mean()
ALL = CAL + ["lag7", "lag14", "roll7"]
d = daily.dropna()
train = d[d["date"] < cut]
test = d[d["date"] >= cut]
print(len(d), "일 · 공부", len(train), "· 시험", len(test))
# ── 결과 ──
# 1674 일 · 공부 1628 · 시험 46
# → 맨 앞 14일은 2주 전 값이 없어서 버립니다. 시험용 46일은 그대로입니다.


# %% [13-2] 단서 일곱 개(ALL)로 선형 회귀를 공부시키고 MAE 를 구하십시오.
from sklearn.linear_model import LinearRegression
lin2 = LinearRegression().fit(train[ALL], train["sales"])
print(f"선형 회귀(전체 단서) MAE: {mean_absolute_error(test['sales'], lin2.predict(test[ALL])):,.0f}")
# ── 결과 ──
# 선형 회귀(전체 단서) MAE: 82,582
# → STEP 12 의 선형 회귀(날짜 단서만)보다 크게 좋아져서 기준선을 조금 넘습니다. 모델이 같아도 단서가 좋아지면 점수가 바뀝니다. 모델을 바꾸기 전에 단서부터 살펴봅니다.


# %% [13-3] 단서 일곱 개로 랜덤 포레스트 회귀(200그루)를 공부시키고 MAE · RMSE 를 구하십시오.
from sklearn.ensemble import RandomForestRegressor
rfr2 = RandomForestRegressor(n_estimators=200, random_state=42, n_jobs=-1).fit(train[ALL], train["sales"])
pred2 = rfr2.predict(test[ALL])
print(f"랜덤 포레스트(전체 단서) MAE: {mean_absolute_error(test['sales'], pred2):,.0f}"
      f" · RMSE: {root_mean_squared_error(test['sales'], pred2):,.0f}")
# ── 결과 ──
# 랜덤 포레스트(전체 단서) MAE: 41,503 · RMSE: 56,974
# → 3부에서 가장 좋은 모델입니다. 빗나간 거리가 기준선(일주일 전 그대로)의 절반에 못 미칩니다.


# %% [13-4] 다섯 가지(기준선 · 선형 회귀 날짜 · 랜덤 포레스트 날짜 · 선형 회귀 전체 · 랜덤 포레스트 전체)의 MAE 를 같은 46일로 다시 재서 한 표로 만드십시오.
from sklearn.ensemble import RandomForestRegressor as RFR
def mae(p): return round(mean_absolute_error(test["sales"], p))
lin1 = LinearRegression().fit(train[CAL], train["sales"])
rfr1 = RFR(n_estimators=200, random_state=42, n_jobs=-1).fit(train[CAL], train["sales"])
board = pd.DataFrame({"모델": ["기준선 (일주일 전)", "선형 회귀 · 날짜", "랜덤 포레스트 · 날짜", "선형 회귀 · 전체", "랜덤 포레스트 · 전체"],
                      "MAE": [mae(test["lag7"]), mae(lin1.predict(test[CAL])), mae(rfr1.predict(test[CAL])),
                              mae(lin2.predict(test[ALL])), mae(pred2)]})
board.sort_values("MAE")
# ── 결과 ──
#              모델     MAE
# 4  랜덤 포레스트 · 전체   41503
# 2  랜덤 포레스트 · 날짜   46628
# 3    선형 회귀 · 전체   82582
# 0   기준선 (일주일 전)   92502
# 1    선형 회귀 · 날짜  126361
# → STEP 07 의 분류 비교표와 같은 모양입니다. 파트 2 에서는 이런 표를 손으로 만들지 않고 MLflow 화면에서 실험을 골라 비교합니다. 공부용이 14줄 줄어서 날짜 단서
#   모델들의 숫자는 STEP 12 와 조금 다릅니다.


# %% [13-5] 일부러 틀려 보십시오. shift(1) 없이 "오늘을 포함한 7일 평균" roll7_leak 을 단서에 하나 더 넣어 선형 회귀를 다시 공부시키고 MAE 를 13-2 와
#    비교하십시오.
daily["roll7_leak"] = daily["sales"].rolling(7).mean()
d2 = daily.dropna()
tr2, te2 = d2[d2["date"] < cut], d2[d2["date"] >= cut]
LEAK = ALL + ["roll7_leak"]
leak = LinearRegression().fit(tr2[LEAK], tr2["sales"])
print(f"누수 모델 MAE: {mean_absolute_error(te2['sales'], leak.predict(te2[LEAK])):,.4f}  ← 너무 좋다")
# ── 결과 ──
# 누수 모델 MAE: 0.0000  ← 너무 좋다
# → MAE 가 거의 0 이고 오류도 나지 않습니다. 선형 회귀가 세 칸으로 오늘 매출을 거꾸로 계산해 냈기 때문입니다. 7 × (roll7_leak − roll7) + lag7 이
#   오늘 매출과 같습니다. 정답이 단서 안에 들어 있었습니다. 이 모델을 서비스에 올리면 오늘 7일 평균을 구하는 데 오늘 매출이 필요하므로 예측할 수가 없습니다. 점수가 믿기 어려울
#   만큼 좋게 나오면 누수부터 확인합니다.


# %% [13-6] 시험 46일 동안의 진짜 매출과 13-3 의 예측을 한 그래프에 겹쳐 그리십시오.
plt.figure(figsize=(10, 3.5))
plt.plot(test["date"], test["sales"], label="진짜", marker="o", markersize=3)
plt.plot(test["date"], pred2, label="예측 (랜덤 포레스트 · 전체 단서)", linestyle="--")
plt.legend(); plt.title("2017-07-01 ~ 08-15 하루 매출: 진짜 vs 예측")
plt.show()
# ── 결과 ──
# (그래프가 Interactive 창에 뜹니다)
# → 예측이 일주일 톱니를 잘 따라갑니다. 두 선이 크게 벌어진 날이 RMSE 를 키운 날입니다. 업무 담당자에게는 MAE 숫자보다 이런 그래프가 더 잘 전달됩니다. 파트 3 의
#   모니터링 대시보드에도 진짜와 예측을 겹친 그래프가 들어갑니다.
