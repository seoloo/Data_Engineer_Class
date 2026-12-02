# ==============================================================================
#  STEP 11  Store Sales 읽기: 슈퍼마켓 54곳 · 300만 줄
#  C:\mlcamp\answer\s11_sales_data.py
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
print("준비 끝")
# ── 결과 ──
# 준비 끝


# %% [11-1] train.csv 를 date 칸을 날짜로 읽어(parse_dates) sales 라는 이름으로 받고, 모양과 칸마다의 자료형을 찍으십시오.
sales = pd.read_csv("data/store-sales/train.csv", parse_dates=["date"])
print(sales.shape)
print(sales.dtypes)
# ── 결과 ──
# (3000888, 6)
# id                      int64
# date           datetime64[us]
# store_nbr               int64
# family                    str
# sales                 float64
# onpromotion             int64
# dtype: object
# → 3,000,888줄 × 6칸입니다. date 가 datetime64 로 나와야 합니다. family 칸의 자료형이 str 로 나오는 것은 pandas 3 에서 바뀐 점입니다(2.x
#   에서는 object).


# %% [11-2] 맨 앞 다섯 줄을 보십시오.
sales.head()
# ── 결과 ──
#    id       date  store_nbr      family  sales  onpromotion
# 0   0 2013-01-01          1  AUTOMOTIVE    0.0            0
# 1   1 2013-01-01          1   BABY CARE    0.0            0
# 2   2 2013-01-01          1      BEAUTY    0.0            0
# 3   3 2013-01-01          1   BEVERAGES    0.0            0
# 4   4 2013-01-01          1       BOOKS    0.0            0
# → 2013-01-01 에 매장 1번의 상품군 매출이 모두 0 입니다. 새해 첫날이라 문을 닫았습니다. 이 데이터에는 0 이 많습니다.


# %% [11-3] 날짜의 처음과 끝, 매장 수, 상품군 수를 찍으십시오.
print(sales["date"].min(), "~", sales["date"].max())
print("매장:", sales["store_nbr"].nunique(), "· 상품군:", sales["family"].nunique())
# ── 결과 ──
# 2013-01-01 00:00:00 ~ 2017-08-15 00:00:00
# 매장: 54 · 상품군: 33
# → 2013-01-01 ~ 2017-08-15, 매장 54곳, 상품군 33개입니다. 하루치가 54 × 33 = 1,782줄입니다.


# %% [11-4] 날짜별로 sales 를 모두 더해 하루 전체 매출 daily 를 만드십시오(날짜와 매출 두 칸). 몇 날짜인지 찍고 앞 다섯 줄을 보십시오.
daily = sales.groupby("date", as_index=False)["sales"].sum()
print(len(daily), "일")
daily.head()
# ── 결과 ──
# 1684 일
#         date          sales
# 0 2013-01-01    2511.618999
# 1 2013-01-02  496092.417944
# 2 2013-01-03  361461.231124
# 3 2013-01-04  354459.677093
# 4 2013-01-05  477350.121229
# → 1,684일입니다. 300만 줄이 1,684줄로 줄었습니다. 2013-01-01 부터 2017-08-15 까지는 1,688일이므로 네 날이 비어 있습니다.


# %% [11-5] daily 를 선 그래프로 그리십시오. (가로 date · 세로 sales)
daily.plot(x="date", y="sales", figsize=(10, 3.5), legend=False, title="Favorita 하루 전체 매출")
plt.show()
# ── 결과 ──
# (그래프가 Interactive 창에 뜹니다)
# → 해마다 조금씩 올라가는 흐름, 연말에 치솟는 봉우리, 바닥까지 떨어지는 날(1월 1일)이 보입니다. 촘촘한 톱니 모양은 일주일 리듬입니다(11-8).


# %% [11-6] 처음부터 끝까지 모든 날짜를 만들고(pd.date_range), daily 에 없는 날짜를 찾으십시오.
full = pd.date_range(daily["date"].min(), daily["date"].max())
missing = full.difference(daily["date"])
print(len(full), "일 중 빠진 날:", list(missing.strftime("%Y-%m-%d")))
# ── 결과 ──
# 1688 일 중 빠진 날: ['2013-12-25', '2014-12-25', '2015-12-25', '2016-12-25']
# → 해마다 12월 25일이 빠져 있습니다. 크리스마스에는 매장이 문을 닫아 기록 자체가 없습니다. 줄이 없는 것과 매출 0 은 다릅니다. 줄이 빠진 채로 일주일 전 값을 구하면
#   크리스마스 다음 주부터 하루씩 밀립니다(STEP 13).


# %% [11-7] 빠진 날을 매출 0 으로 채워 daily 를 다시 만드십시오. (날짜를 인덱스로 → asfreq("D", fill_value=0) → 다시 칸으로)
daily = daily.set_index("date").asfreq("D", fill_value=0).reset_index()
print(len(daily), "일")
print(daily[daily["date"] == "2016-12-25"])
# ── 결과 ──
# 1688 일
#            date  sales
# 1454 2016-12-25    0.0
# → 1,688일이 됐습니다. asfreq("D") 는 하루 간격으로 빈틈없이 줄을 세웁니다. 이제 일곱 줄 위가 정확히 일주일 전입니다.


# %% [11-8] 요일(0 = 월요일)마다 평균 매출을 구하십시오. 크리스마스 0 이 섞이지 않게 매출이 0 보다 큰 날만.
open_days = daily[daily["sales"] > 0]
dow_mean = open_days.groupby(open_days["date"].dt.day_of_week)["sales"].mean()
dow_mean.index = ["월", "화", "수", "목", "금", "토", "일"]
dow_mean.round(0)
# ── 결과 ──
# 월    617543.0
# 화    569926.0
# 수    593245.0
# 목    505269.0
# 금    579574.0
# 토    772206.0
# 일    825218.0
# Name: sales, dtype: float64
# → 토요일과 일요일 매출이 가장 많고 목요일이 가장 적습니다. 요일만 알아도 매출의 큰 흐름을 맞힐 수 있습니다. STEP 12 에서 요일을 첫 단서로 씁니다.


# %% [11-9] 일부러 틀려 보십시오. train.csv 의 앞 다섯 줄을 parse_dates 없이 읽은 뒤, date 칸에서 요일(.dt.day_of_week)을 꺼내 보십시오.
raw = pd.read_csv("data/store-sales/train.csv", nrows=5)
print(raw.dtypes["date"])
raw["date"].dt.day_of_week
# ── 결과 ──
# str
# (오류) AttributeError: Can only use .dt accessor with datetimelike values. Did you mean: 'at'?
# → AttributeError: Can only use .dt accessor with datetimelike values 가 납니다. parse_dates 없이 읽으면 date 칸은
#   날짜가 아니라 글자(str)이고, .dt 는 날짜 칸에서만 쓸 수 있습니다. 날짜 계산에서 이 오류가 나면 읽을 때 parse_dates 를 빠뜨리지 않았는지, 또는
#   pd.to_datetime(raw["date"]) 로 바꿨는지 확인합니다.
