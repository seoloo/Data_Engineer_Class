# ==============================================================================
#  STEP 11  Store Sales 읽기: 슈퍼마켓 54곳 · 300만 줄
#  C:\mlcamp\lab\s11_sales_data.py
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
print("준비 끝")


# %% [11-1] train.csv 를 date 칸을 날짜로 읽어(parse_dates) sales 라는 이름으로 받고, 모양과 칸마다의 자료형을 찍으십시오.





# %% [11-2] 맨 앞 다섯 줄을 보십시오.





# %% [11-3] 날짜의 처음과 끝, 매장 수, 상품군 수를 찍으십시오.





# %% [11-4] 날짜별로 sales 를 모두 더해 하루 전체 매출 daily 를 만드십시오(날짜와 매출 두 칸). 몇 날짜인지 찍고 앞 다섯 줄을 보십시오.





# %% [11-5] daily 를 선 그래프로 그리십시오. (가로 date · 세로 sales)





# %% [11-6] 처음부터 끝까지 모든 날짜를 만들고(pd.date_range), daily 에 없는 날짜를 찾으십시오.





# %% [11-7] 빠진 날을 매출 0 으로 채워 daily 를 다시 만드십시오. (날짜를 인덱스로 → asfreq("D", fill_value=0) → 다시 칸으로)





# %% [11-8] 요일(0 = 월요일)마다 평균 매출을 구하십시오. 크리스마스 0 이 섞이지 않게 매출이 0 보다 큰 날만.





# %% [11-9] 일부러 틀려 보십시오. train.csv 의 앞 다섯 줄을 parse_dates 없이 읽은 뒤, date 칸에서 요일(.dt.day_of_week)을 꺼내 보십시오.
