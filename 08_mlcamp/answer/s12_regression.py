# ==============================================================================
#  STEP 12  회귀의 채점: MAE 와 RMSE, 일주일 전 매출이라는 기준선
#  C:\mlcamp\answer\s12_regression.py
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
# ── 결과 ──
# 날짜: 1688 일


# %% [12-1] 날짜에서 단서 칸 네 개를 만드십시오. 요일(dow) · 월(month) · 일(day) · 연도(year). 앞 세 줄을 보십시오.
daily["dow"] = daily["date"].dt.day_of_week
daily["month"] = daily["date"].dt.month
daily["day"] = daily["date"].dt.day
daily["year"] = daily["date"].dt.year
CAL = ["dow", "month", "day", "year"]
daily.head(3)
# ── 결과 ──
#         date          sales  dow  month  day  year
# 0 2013-01-01    2511.618999    1      1    1  2013
# 1 2013-01-02  496092.417944    2      1    2  2013
# 2 2013-01-03  361461.231124    3      1    3  2013
# → 날짜 하나에서 숫자 칸 네 개가 나왔습니다. 모델은 날짜를 그대로 읽지 못하므로 숫자로 풀어 줍니다.


# %% [12-2] 2017-07-01 을 경계로 공부용(train)과 시험용(test)으로 자르고, 각각 며칠이며 날짜가 어디서 어디까지인지 찍으십시오.
cut = pd.Timestamp("2017-07-01")
train = daily[daily["date"] < cut]
test = daily[daily["date"] >= cut]
print("공부:", len(train), "일", train["date"].min().date(), "~", train["date"].max().date())
print("시험:", len(test), "일", test["date"].min().date(), "~", test["date"].max().date())
# ── 결과 ──
# 공부: 1642 일 2013-01-01 ~ 2017-06-30
# 시험: 46 일 2017-07-01 ~ 2017-08-15
# → train_test_split 은 쓰지 않았습니다. 무작위로 섞으면 미래 데이터가 공부용에 들어가기 때문입니다. 시험용 46일은 공부용의 모든 날짜보다 뒤에 있습니다.


# %% [12-3] 기준선을 만드십시오. 매출을 7줄 아래로 민 lag7 칸(= 일주일 전 매출)을 만들고, 시험 46일 동안 "lag7 그대로" 를 예측으로 쳤을 때의 MAE 를 구하십시오.
from sklearn.metrics import mean_absolute_error
daily["lag7"] = daily["sales"].shift(7)
test = daily[daily["date"] >= cut]
base_mae = mean_absolute_error(test["sales"], test["lag7"])
print(f"기준선(일주일 전 그대로) MAE: {base_mae:,.0f}")
# ── 결과 ──
# 기준선(일주일 전 그대로) MAE: 92,502
# → 하루 평균 매출이 70만 ~ 80만쯤인데, 일주일 전 값으로 맞히면 9만쯤 빗나갑니다. 모델이 넘어야 할 숫자입니다. lag7 을 만든 뒤 test 를 다시 자른 까닭은, 새로
#   만든 칸이 미리 잘라 둔 표에는 들어가지 않기 때문입니다.


# %% [12-4] MAE 를 손으로(빗나간 거리의 절댓값 평균) 구해 12-3 과 같은지 보십시오.
err = test["sales"] - test["lag7"]
print(f"손으로: {err.abs().mean():,.0f}")
# ── 결과 ──
# 손으로: 92,502
# → 같은 숫자입니다. 함수 이름이 길어도 계산은 한 줄입니다.


# %% [12-5] RMSE 를 손으로(빗나간 거리 제곱의 평균에 루트) 구하고, root_mean_squared_error 와 같은지 보십시오.
from sklearn.metrics import root_mean_squared_error
print(f"손으로: {np.sqrt((err ** 2).mean()):,.0f}")
print(f"함수로: {root_mean_squared_error(test['sales'], test['lag7']):,.0f}")
# ── 결과 ──
# 손으로: 121,762
# 함수로: 121,762
# → RMSE 가 MAE 보다 큽니다. 크게 빗나간 날이 며칠 있다는 뜻입니다.

# %% [12-5 바꿔 보기 ①] 빗나간 거리가 [10, 10, 10, 10] 인 경우와 [0, 0, 0, 40] 인 경우의 MAE · RMSE 를 손으로 구해 비교해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
for e in [np.array([10, 10, 10, 10]), np.array([0, 0, 0, 40])]:
    print(e, "MAE", np.abs(e).mean(), "· RMSE", np.sqrt((e ** 2).mean()))
# ── 결과 ──
# [10 10 10 10] MAE 10.0 · RMSE 10.0
# [ 0  0  0 40] MAE 10.0 · RMSE 20.0
# → 바꾸면 MAE 는 둘 다 10 이고, RMSE 는 10 과 20 입니다. 제곱을 하면 큰 오차가 훨씬 커지기 때문입니다. 날마다 조금씩 틀리는 모델과 하루 크게 틀리는 모델을
#   MAE 는 같게 보고 RMSE 는 다르게 봅니다. 재고가 하루라도 바닥나면 안 되는 가게라면 RMSE 를 봅니다.


# %% [12-6] 날짜 단서 네 개(CAL)로 선형 회귀(LinearRegression)를 공부시키고 시험 MAE 를 기준선과 비교하십시오.
from sklearn.linear_model import LinearRegression
lin = LinearRegression().fit(train[CAL], train["sales"])
lin_mae = mean_absolute_error(test["sales"], lin.predict(test[CAL]))
print(f"선형 회귀(날짜 단서) MAE: {lin_mae:,.0f}  · 기준선: {base_mae:,.0f}")
# ── 결과 ──
# 선형 회귀(날짜 단서) MAE: 126,202  · 기준선: 92,502
# → 기준선보다 못합니다. 선형 회귀는 요일 숫자가 1 커질 때마다 매출이 일정하게 늘거나 준다고 보기 때문에, 월요일(0)과 일요일(6)을 제대로 다루지 못합니다. 모델을 만든다고 늘
#   좋아지지는 않으므로 기준선과 비교해 봐야 합니다.


# %% [12-7] 같은 단서로 랜덤 포레스트 회귀(RandomForestRegressor, n_estimators=200, random_state=42, n_jobs=-1)를 공부시키고 MAE 를
#    비교하십시오.
from sklearn.ensemble import RandomForestRegressor
rfr = RandomForestRegressor(n_estimators=200, random_state=42, n_jobs=-1)
rfr.fit(train[CAL], train["sales"])
rfr_mae = mean_absolute_error(test["sales"], rfr.predict(test[CAL]))
print(f"랜덤 포레스트(날짜 단서) MAE: {rfr_mae:,.0f}  · 기준선: {base_mae:,.0f}")
# ── 결과 ──
# 랜덤 포레스트(날짜 단서) MAE: 45,910  · 기준선: 92,502
# → 기준선보다 좋습니다. 나무는 "요일이 5 이상인가?" 처럼 구간으로 묻기 때문에 주말 효과를 잡아냅니다. 분류의 RandomForestClassifier 와 쓰는 법(fit,
#   predict)이 같습니다.
