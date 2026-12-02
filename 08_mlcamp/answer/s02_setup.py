# ==============================================================================
#  STEP 02  실습 폴더와 가상환경: C:\mlcamp
#  C:\mlcamp\answer\s02_setup.py
#  셀 안에 커서를 두고 Shift+Enter 로 실행합니다. 위에서부터 순서대로.
#  정답 파일입니다. 먼저 lab 파일에 혼자 써 본 다음에 여십시오.
#  '# ── 결과' 아래 주석은 작성 환경에서 실제로 실행한 출력입니다. (걸린 초는 PC 마다 다릅니다)
# ==============================================================================

# %% [준비] 실행만 하세요. 이 파일을 열면 맨 처음 한 번 (Shift+Enter)
import os, sys
os.chdir(r"C:\mlcamp")
print("파이썬:", sys.version.split()[0])
print("지금 폴더:", os.getcwd())
# ── 결과 ──
# 파이썬: 3.13.18
# 지금 폴더: C:\mlcamp


# %% [02-1] 오늘 쓸 패키지 다섯 개를 import 하고, 각각의 버전을 한 줄씩 찍으십시오. (pandas · numpy · sklearn · matplotlib · joblib. 모듈마다
#    __version__ 이 있습니다)
import pandas, numpy, sklearn, matplotlib, joblib
for m in [pandas, numpy, sklearn, matplotlib, joblib]:
    print(m.__name__, m.__version__)
# ── 결과 ──
# pandas 3.0.5
# numpy 2.5.4
# sklearn 1.9.1
# matplotlib 3.11.2
# joblib 1.6.0
# → 버전 숫자가 표지와 같아야 합니다. 다르면 인터프리터를 잘못 고른 것입니다(오른쪽 아래가 Python313 이면 전역 파이썬). scikit-learn 은 설치할 때 이름과
#   import 할 때 이름(sklearn)이 다릅니다. 부록 A 에 자주 나오는 오류로 정리해 두었습니다.


# %% [02-2] data 폴더에 creditcard.csv 가 있는지, 크기가 몇 바이트인지 확인하십시오. (os.path.exists · os.path.getsize)
print(os.path.exists("data/creditcard.csv"))
print(os.path.getsize("data/creditcard.csv"))
# ── 결과 ──
# True
# 150828752
# → 150828752 바이트면 Kaggle 원본과 같은 파일입니다. 크기가 다르면 다운로드가 덜 된 것입니다. [준비] 셀의 os.chdir 덕분에 "data/…" 라고만 써도
#   C:\mlcamp\data 를 찾습니다.


# %% [02-3] data\store-sales 폴더 안의 파일 이름을 가나다순으로 찍으십시오. (os.listdir · sorted)
print(sorted(os.listdir("data/store-sales")))
# ── 결과 ──
# ['holidays_events.csv', 'oil.csv', 'sample_submission.csv', 'stores.csv', 'test.csv', 'train.csv', 'transactions.csv']
# → 일곱 개가 다 있어야 합니다. 3부에서는 train.csv 만 쓰고, 나머지는 마무리 문제와 부록 C 에서 씁니다.


# %% [02-4] 그래프 한 장을 띄워 보십시오. 맑은 고딕 글꼴을 쓰게 하고, [1, 3, 2] 를 선 그래프로, 제목은 "첫 그래프" 로.
import matplotlib.pyplot as plt
plt.rcParams["font.family"] = "Malgun Gothic"
plt.rcParams["axes.unicode_minus"] = False
plt.plot([1, 3, 2])
plt.title("첫 그래프")
plt.show()
# ── 결과 ──
# (그래프가 Interactive 창에 뜹니다)
# → Interactive 창 안에 그래프가 뜹니다. 제목이 □□□ 로 나오면 글꼴 줄을 빼먹은 것입니다. 앞으로 모든 [준비] 셀에 이 두 줄이 들어 있습니다.

# %% [02-4 바꿔 보기 ①] plt.rcParams 두 줄을 지우고, Interactive 창을 다시 시작(창 위 ⟳ Restart)한 뒤 같은 그래프를 그려 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
import matplotlib.pyplot as plt
plt.rcParams["font.family"] = "DejaVu Sans"      # 다시 시작한 것과 같은 상태 (기본 글꼴)
plt.plot([1, 3, 2])
plt.title("첫 그래프")
plt.show()
# ── 결과 ──
# (경고) UserWarning: Glyph 52395 (\N{HANGUL SYLLABLE CEOS}) missing from font(s) DejaVu Sans.
# (경고) UserWarning: Glyph 44536 (\N{HANGUL SYLLABLE GEU}) missing from font(s) DejaVu Sans.
# (경고) … (같은 종류의 경고 6개 더)
# (그래프가 Interactive 창에 뜹니다)
# → 바꾸면 제목이 네모 칸(□□□)으로 나옵니다. PC 에 따라 Glyph … missing 경고가 함께 뜹니다. 기본 글꼴(DejaVu Sans)에는 한글 글자 모양이 없기
#   때문입니다. 한글 그래프가 깨지면 글꼴부터 확인합니다.
