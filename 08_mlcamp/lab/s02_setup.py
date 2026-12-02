# ==============================================================================
#  STEP 02  실습 폴더와 가상환경: C:\mlcamp
#  C:\mlcamp\lab\s02_setup.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  문제 아래 빈 줄에 직접 치십시오. 복사·붙여넣기 하지 않습니다.
# ==============================================================================

# %% [준비] 실행만 하세요. 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os, sys
os.chdir(r"C:\mlcamp")
print("파이썬:", sys.version.split()[0])
print("지금 폴더:", os.getcwd())


# %% [02-1] 오늘 쓸 패키지 다섯 개를 import 하고, 각각의 버전을 한 줄씩 찍으십시오. (pandas · numpy · sklearn · matplotlib · joblib. 모듈마다
#    __version__ 이 있습니다)





# %% [02-2] data 폴더에 creditcard.csv 가 있는지, 크기가 몇 바이트인지 확인하십시오. (os.path.exists · os.path.getsize)





# %% [02-3] data\store-sales 폴더 안의 파일 이름을 가나다순으로 찍으십시오. (os.listdir · sorted)





# %% [02-4] 그래프 한 장을 띄워 보십시오. 맑은 고딕 글꼴을 쓰게 하고, [1, 3, 2] 를 선 그래프로, 제목은 "첫 그래프" 로.





# %% [02-4 바꿔 보기 ①] plt.rcParams 두 줄을 지우고, Interactive 창을 다시 시작(창 위 ⟳ Restart)한 뒤 같은 그래프를 그려 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
