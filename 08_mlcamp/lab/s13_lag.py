# ==============================================================================
#  STEP 13  과거로 미래를 맞힌다: lag 단서와 누수
#  C:\mlcamp\lab\s13_lag.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  문제 아래 빈 줄에 직접 치십시오. 복사·붙여넣기 하지 않습니다.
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


# %% [13-1] lag14(2주 전 매출)와 roll7(어제까지 7일 평균. shift(1) 다음 rolling(7).mean())을 만드십시오. 맨 앞은 빈칸이 생기니 빈칸 있는 줄을 버리고,
#    공부용 · 시험용으로 다시 자르십시오.





# %% [13-2] 단서 일곱 개(ALL)로 선형 회귀를 공부시키고 MAE 를 구하십시오.





# %% [13-3] 단서 일곱 개로 랜덤 포레스트 회귀(200그루)를 공부시키고 MAE · RMSE 를 구하십시오.





# %% [13-4] 다섯 가지(기준선 · 선형 회귀 날짜 · 랜덤 포레스트 날짜 · 선형 회귀 전체 · 랜덤 포레스트 전체)의 MAE 를 같은 46일로 다시 재서 한 표로 만드십시오.





# %% [13-5] 일부러 틀려 보십시오. shift(1) 없이 "오늘을 포함한 7일 평균" roll7_leak 을 단서에 하나 더 넣어 선형 회귀를 다시 공부시키고 MAE 를 13-2 와
#    비교하십시오.





# %% [13-6] 시험 46일 동안의 진짜 매출과 13-3 의 예측을 한 그래프에 겹쳐 그리십시오.
