# ==============================================================================
#  STEP 08  확률과 기준선: 몇 % 부터 사기라고 할까
#  C:\mlcamp\answer\s08_threshold.py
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
plt.rcParams["font.family"] = "Malgun Gothic"      # 그래프 한글 (윈도 맑은 고딕)
plt.rcParams["axes.unicode_minus"] = False
df = pd.read_csv("data/creditcard.csv")
print("거래:", len(df), "건 · 칸:", df.shape[1], "개")

from sklearn.model_selection import train_test_split
X = df.drop(columns="Class")
y = df["Class"]
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, random_state=42, stratify=y)
print("공부용:", len(X_train), "· 시험용:", len(X_test), "· 시험지 속 사기:", y_test.sum())

from sklearn.ensemble import RandomForestClassifier
rf = RandomForestClassifier(n_estimators=100, n_jobs=-1, random_state=42)
rf.fit(X_train, y_train)                         # STEP 07 의 모델 (30초 ~ 1분 30초)
print("rf 학습 끝")
# ── 결과 ──
# 거래: 284807 건 · 칸: 31 개
# 공부용: 227845 · 시험용: 56962 · 시험지 속 사기: 98
# rf 학습 끝


# %% [08-1] 시험지 앞 다섯 건의 predict_proba 를 찍고, 사기일 확률(두 번째 칸)만 proba 라는 이름으로 꺼내 두십시오.
print(rf.predict_proba(X_test)[:5])
proba = rf.predict_proba(X_test)[:, 1]
print(proba[:5])
# ── 결과 ──
# [[1.   0.  ]
#  [1.   0.  ]
#  [0.97 0.03]
#  [1.   0.  ]
#  [1.   0.  ]]
# [0.   0.   0.03 0.   0.  ]
# → 줄마다 [정상일 확률, 사기일 확률] 이고 두 숫자를 더하면 1 입니다. [:, 1] 은 모든 줄의 두 번째 칸이라는 뜻입니다. 0.01 은 백 그루 중 한 그루가 사기라고
#   답했다는 뜻입니다.


# %% [08-2] 진짜 사기 98건과 진짜 정상 거래의 사기 확률 평균 · 가운데 값을 비교하십시오.
s = pd.Series(proba, index=y_test.index)
print("진짜 사기:", s[y_test == 1].mean().round(3), "/", s[y_test == 1].median().round(3))
print("진짜 정상:", s[y_test == 0].mean().round(4), "/", s[y_test == 0].median().round(4))
# ── 결과 ──
# 진짜 사기: 0.741 / 0.9
# 진짜 정상: 0.0005 / 0.0
# → 진짜 정상 거래의 가운데 값은 0 입니다. 백 그루가 모두 정상이라고 답한 거래가 절반 이상이라는 뜻입니다. 진짜 사기는 대부분 확률이 높지만 평균이 1 은 아닙니다. 확률이 낮게
#   나온 몇 건이 놓친 사기입니다.


# %% [08-3] 기준선 0.5 로 직접 0 · 1 을 만들고(proba >= 0.5), rf.predict 와 완전히 같은지 확인하십시오.
pred_05 = (proba >= 0.5).astype(int)
print((pred_05 == rf.predict(X_test)).all())
# ── 결과 ──
# True
# → True 입니다. predict 는 확률이 0.5 이상이면 1 로 바꾼 결과와 같습니다. 이제 이 0.5 를 직접 정할 수 있습니다.


# %% [08-4] 기준선을 0.3 으로 내려 혼동 행렬 · 재현율 · 정밀도를 0.5 일 때와 비교하십시오.
from sklearn.metrics import confusion_matrix, recall_score, precision_score
for th in [0.5, 0.3]:
    p = (proba >= th).astype(int)
    print(f"기준선 {th}:", confusion_matrix(y_test, p).ravel(),
          "재현율", round(recall_score(y_test, p), 4), "정밀도", round(precision_score(y_test, p), 4))
# ── 결과 ──
# 기준선 0.5: [56859     5    18    80] 재현율 0.8163 정밀도 0.9412
# 기준선 0.3: [56850    14    12    86] 재현율 0.8776 정밀도 0.86
# → ravel 순서는 tn, fp, fn, tp 입니다. 0.3 으로 내리면 놓친 사기(fn)가 줄고 괜히 막음(fp)이 늘어납니다. 모델을 다시 학습하지 않고 숫자 하나만 바꿨다는
#   점을 짚어 줍니다.


# %% [08-5] 기준선을 0.1 부터 0.9 까지 0.1 씩 바꾸며 잡음 · 괜히 막음 · 놓침 · 재현율 · 정밀도를 한 표로 만드십시오.
rows = []
for th in np.round(np.arange(0.1, 1.0, 0.1), 1):     # np.round: 0.30000000000000004 같은 값 막기
    p = (proba >= th).astype(int)
    tn, fp, fn, tp = confusion_matrix(y_test, p).ravel()
    rows.append({"기준선": th, "잡음": tp, "괜히 막음": fp, "놓침": fn,
                 "재현율": round(tp / (tp + fn), 3), "정밀도": round(tp / (tp + fp), 3)})
th_table = pd.DataFrame(rows)
th_table
# ── 결과 ──
#    기준선  잡음  괜히 막음  놓침    재현율    정밀도
# 0  0.1  87     34  11  0.888  0.719
# 1  0.2  86     22  12  0.878  0.796
# 2  0.3  86     14  12  0.878  0.860
# 3  0.4  84      6  14  0.857  0.933
# 4  0.5  80      5  18  0.816  0.941
# 5  0.6  76      2  22  0.776  0.974
# 6  0.7  71      2  27  0.724  0.973
# 7  0.8  61      2  37  0.622  0.968
# 8  0.9  50      1  48  0.510  0.980
# → np.round 를 쓴 까닭: 0.1 을 세 번 더하면 컴퓨터 안에서는 0.30000000000000004 가 되어, 확률이 정확히 0.3 인 거래(나무 30그루가 사기라고 한
#   거래)가 빠집니다. 실무에서는 이 표를 업무 담당자에게 보여 주고 기준선을 함께 고릅니다. 사기 한 건을 더 잡는 대신 정상 손님 몇 명을 불편하게 해도 되는지 묻는 것입니다. 이
#   과목에서는 0.5 를 그대로 쓰고, 파트 2 에서 이 값을 API 설정으로 꺼내 둡니다.


# %% [08-6] 진짜 사기와 진짜 정상의 사기 확률을 겹친 히스토그램으로 그리십시오. 정상 거래가 너무 많으니 세로축을 로그(log=True)로.
plt.hist(s[y_test == 0], bins=50, alpha=0.6, label="진짜 정상", log=True)
plt.hist(s[y_test == 1], bins=50, alpha=0.6, label="진짜 사기", log=True, color="crimson")
plt.axvline(0.5, color="k", linestyle="--")
plt.xlabel("사기일 확률"); plt.legend(); plt.title("확률 분포와 기준선 0.5")
plt.show()
# ── 결과 ──
# (그래프가 Interactive 창에 뜹니다)
# → 칠판 그림을 실제 데이터로 그렸습니다. 점선 왼쪽의 빨간 막대가 놓친 사기, 오른쪽의 파란 막대가 괜히 막은 정상 거래입니다. 로그 축을 쓰지 않으면 정상 거래 5만 6천 건에
#   가려 빨간 막대가 보이지 않습니다.


# %% [08-7] 기준선과 상관없이 "사기를 얼마나 위쪽 순위에 올렸나" 를 재는 평균 정밀도(average_precision_score)를 구하십시오. 넣는 것은 0 · 1 이 아니라
#    확률입니다.
from sklearn.metrics import average_precision_score
ap = average_precision_score(y_test, proba)
print("평균 정밀도(AP):", round(ap, 4))
# ── 결과 ──
# 평균 정밀도(AP): 0.8734
# → 1 에 가까울수록 사기를 확률 순위 맨 위에 모아 둔 모델입니다. 기준선을 아직 정하지 않았을 때 모델끼리 비교하는 숫자로 씁니다. STEP 09 의 실험 노트에는 F1 과 AP
#   를 함께 적습니다.

# %% [08-7 바꿔 보기 ①] 확률 대신 0 · 1 답(rf.predict)을 넣어 AP 를 구해 보십시오.
#    위 정답을 이렇게 바꾸면 어떻게 보일지 먼저 예상하고, 직접 쳐서 확인하십시오.
print(round(average_precision_score(y_test, rf.predict(X_test)), 4))
# ── 결과 ──
# 0.7686
# → 바꾸면 오류 없이 더 낮은 숫자가 나옵니다. 0 과 1 에는 순위 정보가 없어서 순위를 얼마나 잘 매겼는지 잴 수 없기 때문입니다. 이름에 proba 나 score 가 들어간
#   지표에는 확률을 넣습니다.


# %% [08-8] 정밀도-재현율 곡선을 그리십시오. (PrecisionRecallDisplay.from_predictions)
from sklearn.metrics import PrecisionRecallDisplay
PrecisionRecallDisplay.from_predictions(y_test, proba, name="랜덤 포레스트")
plt.title("정밀도-재현율 곡선")
plt.show()
# ── 결과 ──
# (그래프가 Interactive 창에 뜹니다)
# → 08-5 의 표를 기준선을 아주 촘촘히 옮겨 가며 그린 그래프입니다. 오른쪽 위 모서리에 가까울수록 좋은 모델이고, 곡선 아래 넓이가 08-7 의 AP 입니다.


# %% [08-9] 드문 쪽(사기)에 가중치를 더 주는 class_weight="balanced" 로 랜덤 포레스트를 하나 더 만들어 재현율 · 정밀도를 rf 와 비교하십시오. (학습 1분 안팎)
rf_bal = RandomForestClassifier(n_estimators=100, n_jobs=-1, random_state=42, class_weight="balanced")
rf_bal.fit(X_train, y_train)
for name, m in [("rf", rf), ("rf_bal", rf_bal)]:
    p = m.predict(X_test)
    print(name, "재현율", round(recall_score(y_test, p), 4), "정밀도", round(precision_score(y_test, p), 4),
          "AP", round(average_precision_score(y_test, m.predict_proba(X_test)[:, 1]), 4))
# ── 결과 ──
# rf 재현율 0.8163 정밀도 0.9412 AP 0.8734
# rf_bal 재현율 0.7857 정밀도 0.9059 AP 0.8629
# → 인터넷에서는 불균형 데이터에 class_weight="balanced" 를 쓰라는 글을 많이 봅니다. 이 데이터의 랜덤 포레스트에서는 기대만큼 좋아지지 않습니다. 남이 추천한
#   설정도 우리 데이터로 직접 재 보고 골라야 하고, 그러려면 실험 결과를 기록해 두어야 합니다(STEP 09).
