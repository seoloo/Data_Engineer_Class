# ==============================================================================
#  STEP 12  회귀의 채점: MAE 와 RMSE, 일주일 전 매출이라는 기준선
#  C:\mlcamp\lab\s12_regression.py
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


# %% [12-1] 날짜에서 단서 칸 네 개를 만드십시오. 요일(dow) · 월(month) · 일(day) · 연도(year). 앞 세 줄을 보십시오.





# %% [12-2] 2017-07-01 을 경계로 공부용(train)과 시험용(test)으로 자르고, 각각 며칠이며 날짜가 어디서 어디까지인지 찍으십시오.





# %% [12-3] 기준선을 만드십시오. 매출을 7줄 아래로 민 lag7 칸(= 일주일 전 매출)을 만들고, 시험 46일 동안 "lag7 그대로" 를 예측으로 쳤을 때의 MAE 를 구하십시오.





# %% [12-4] MAE 를 손으로(빗나간 거리의 절댓값 평균) 구해 12-3 과 같은지 보십시오.





# %% [12-5] RMSE 를 손으로(빗나간 거리 제곱의 평균에 루트) 구하고, root_mean_squared_error 와 같은지 보십시오.





# %% [12-5 바꿔 보기 ①] 빗나간 거리가 [10, 10, 10, 10] 인 경우와 [0, 0, 0, 40] 인 경우의 MAE · RMSE 를 손으로 구해 비교해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.





# %% [12-6] 날짜 단서 네 개(CAL)로 선형 회귀(LinearRegression)를 공부시키고 시험 MAE 를 기준선과 비교하십시오.





# %% [12-7] 같은 단서로 랜덤 포레스트 회귀(RandomForestRegressor, n_estimators=200, random_state=42, n_jobs=-1)를 공부시키고 MAE 를
#    비교하십시오.
