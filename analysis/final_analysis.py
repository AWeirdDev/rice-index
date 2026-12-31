# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib>=3.9", "numpy>=2.0", "pandas>=2.2", "scipy>=1.14"]
# ///
"""期末專題：重算報告書的主要數字，並畫出簡報用的五張圖。

執行：uv run analysis/final_analysis.py
只讀取本 repo 的 data/，圖片輸出到 analysis/figures/。
"""

import tempfile
import urllib.request
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib import font_manager
from matplotlib.patches import Patch
from scipy import stats

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT = Path(__file__).resolve().parent / "figures"
FONT_URL = "https://raw.githubusercontent.com/notofonts/noto-cjk/main/Sans/OTF/TraditionalChinese/NotoSansCJKtc-Regular.otf"

RICE_REGIONS = ["Eastern Asia", "South-eastern Asia", "Southern Asia"]
BLUE, LIGHT_BLUE, ORANGE, LIGHT_ORANGE, GRAY = "#257de0", "#A9C9F2", "#f47230", "#F9B999", "#9c9c9c"
INK, MUTED = "#1B2A41", "#4A5568"
ZH = {
    "PAK": "巴基斯坦", "LKA": "斯里蘭卡", "THA": "泰國", "IND": "印度", "VNM": "越南",
    "PHL": "菲律賓", "IDN": "印尼", "MYS": "馬來西亞", "SGP": "新加坡", "CHN": "中國",
    "KOR": "南韓", "TWN": "臺灣", "JPN": "日本", "HKG": "香港",
}


def load() -> pd.DataFrame:
    """合併四份資料，算出兩個指數相對 ICP PPP 的偏離（公式見報告書第五章）。"""
    big_mac = pd.read_csv(DATA / "big-mac-raw-index.csv")
    icp = pd.read_csv(DATA / "p_icp-2021-cycle" / "Data.csv")
    rice = pd.read_csv(DATA / "rice_prices_by_country.csv")
    regions = pd.read_csv(DATA / "continents2.csv")
    col = next(c for c in icp.columns if "9260000" in c)  # 家庭個人消費支出（不含住房）

    def icp_series(code: str, name: str) -> pd.DataFrame:
        # 排除 (Benchmark) 彙總列，只留 2021 年的單一經濟體
        keep = (
            (icp["Classification Code"] == code)
            & (icp["Time"] == 2021)
            & ~icp["Country Name"].str.contains("(Benchmark)", regex=False, na=False)
        )
        out = icp.loc[keep, ["Country Code", col]].set_axis(["country_code", name], axis=1)
        out[name] = pd.to_numeric(out[name], errors="coerce")
        return out.dropna().drop_duplicates("country_code")

    mac_2021 = big_mac[big_mac["date"] == "2021-07-01"]
    # 米價約為 2025 年底的美元價，用資料庫最新一期（2025-01-01）的匯率換回當地貨幣
    fx = big_mac.loc[big_mac["date"] == big_mac["date"].max(), ["iso_a3", "dollar_ex"]]
    fx = fx.set_axis(["country_code", "fx"], axis=1)
    rice = rice[["iso_alpha3", "price_usd_per_kg"]].set_axis(["country_code", "rice_usd"], axis=1)
    rice = rice.drop_duplicates("country_code").merge(fx, how="left")
    rice["rice_local"] = rice["rice_usd"] * rice["fx"]
    regions = regions[regions["alpha-3"] != "ATA"]
    regions = pd.DataFrame(
        {"country_code": regions["alpha-3"], "region": regions["sub-region"].fillna(regions["region"])}
    )

    df = (
        mac_2021[["iso_a3", "name", "local_price"]]
        .rename(columns={"iso_a3": "country_code"})
        .merge(icp_series("PPPGlob", "ppp"))
        .merge(rice, how="left")
        .merge(regions, how="left")
        .merge(icp_series("PCAP.PP", "spending"), how="left")
    )
    us_price = df.loc[df["country_code"] == "USA", "local_price"].iloc[0]
    japan = df[df["country_code"] == "JPN"].iloc[0]
    df["zh"] = df["country_code"].map(ZH)
    df["rice_culture"] = df["region"].isin(RICE_REGIONS)
    df["mac_dev"] = df["local_price"] / us_price / df["ppp"] - 1
    df["rice_dev"] = df["rice_local"] / japan["rice_local"] * japan["ppp"] / df["ppp"] - 1
    df["delta"] = df["rice_dev"].abs() - df["mac_dev"].abs()  # < 0 代表米食指數較準
    return df


def rebase(asia: pd.DataFrame) -> pd.DataFrame:
    """輪流以每一國當基準，重算米食指數的偏離。"""
    rows = []
    for _, base in asia.iterrows():
        dev = asia["rice_local"] / base["rice_local"] * base["ppp"] / asia["ppp"] - 1
        rows.append({"zh": base["zh"], "median": dev.median() * 100, "mean_abs": dev.abs().mean() * 100})
    return pd.DataFrame(rows).sort_values("median", ascending=False).reset_index(drop=True)


def check(df: pd.DataFrame, asia: pd.DataFrame, bases: pd.DataFrame) -> None:
    """和報告書寫的數字逐一比對，不一致就中止。"""
    area, other = df[df["rice_culture"]], df[~df["rice_culture"]]
    valid = df.dropna(subset=["delta"])
    fit = stats.linregress(np.log10(df["spending"]), df["mac_dev"])
    expected = {
        "可比較國家數": (len(df), 53),
        "可計算米食指數": (len(valid), 43),
        "米食指數較準（43 國）": (int((valid["delta"] < 0).sum()), 11),
        "米食文化區 |大麥克偏離| 平均": (round(area["mac_dev"].abs().mean() * 100, 1), 42.6),
        "其他地區 |大麥克偏離| 平均": (round(other["mac_dev"].abs().mean() * 100, 1), 23.4),
        "Welch t 檢定 p": (
            round(stats.ttest_ind(area["mac_dev"].abs(), other["mac_dev"].abs(), equal_var=False).pvalue, 3), 0.126),
        "12 國 |米食偏離| 平均": (round(asia["rice_dev"].abs().mean() * 100, 1), 44.5),
        "12 國 |大麥克偏離| 平均": (round(asia["mac_dev"].abs().mean() * 100, 1), 40.1),
        "米食偏離中位數": (round(asia["rice_dev"].median() * 100, 1), -55.2),
        "Wilcoxon p": (round(stats.wilcoxon(asia["rice_dev"].abs(), asia["mac_dev"].abs()).pvalue, 3), 0.569),
        "換基準的最低平均誤差": (round(bases["mean_abs"].min(), 1), 40.1),
        "皮爾森 r": (round(fit.rvalue, 3), -0.598),
        "R²": (round(fit.rvalue**2, 3), 0.357),
    }
    for name, (got, want) in expected.items():
        print(f"{'OK ' if got == want else 'BAD'} {name}: {got}")
    bad = [name for name, (got, want) in expected.items() if got != want]
    if bad:
        raise SystemExit(f"和報告書不一致：{bad}")


def setup_style() -> None:
    font = Path(tempfile.gettempdir()) / "NotoSansCJKtc-Regular.otf"
    if not font.exists():
        urllib.request.urlretrieve(FONT_URL, font)
    font_manager.fontManager.addfont(font)
    plt.rcParams.update({
        "font.family": font_manager.FontProperties(fname=font).get_name(),
        "axes.unicode_minus": False, "font.size": 14, "text.color": INK,
        "axes.labelcolor": MUTED, "xtick.color": MUTED, "ytick.color": INK, "axes.edgecolor": "#B8C0CC",
    })


def new_axes(xlabel: str, grid: str = "x"):
    fig, ax = plt.subplots(figsize=(7.6, 5), layout="constrained")
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.tick_params(length=0)
    ax.grid(axis=grid, color="#E6EAF0")
    ax.set_axisbelow(True)
    ax.set_xlabel(xlabel, fontsize=13)
    return fig, ax


def label(ax, value: float, y: float, size: float = 12) -> None:
    ax.text(value + (3 if value >= 0 else -3), y, f"{value:+.1f}".replace("-", "−"), va="center",
            ha="left" if value >= 0 else "right", fontsize=size, color=MUTED)


def save(fig, name: str) -> None:
    fig.savefig(OUT / f"{name}.png", dpi=160, facecolor="white")
    plt.close(fig)


def draw(df: pd.DataFrame, asia: pd.DataFrame, bases: pd.DataFrame) -> None:
    legend = {"frameon": True, "edgecolor": "none"}
    height = 0.38

    area = df[df["rice_culture"]].sort_values("mac_dev")
    fig, ax = new_axes("大麥克指數相對 ICP PPP 的偏離（%）")
    values = area["mac_dev"] * 100
    ax.barh(area["zh"], values, color=[ORANGE if v > 0 else LIGHT_ORANGE for v in values], height=0.66)
    for y, v in enumerate(values):
        label(ax, v, y)
    ax.axvline(0, color=INK, lw=1.2)
    ax.set_xlim(-65, 175)
    save(fig, "fig4_big_mac_deviation")

    asia = asia.sort_values("mac_dev")
    y = np.arange(len(asia))
    fig, ax = new_axes("相對 ICP PPP 的偏離（%）")
    ax.barh(y + height / 2, asia["mac_dev"] * 100, height, color=ORANGE, label="大麥克指數")
    ax.barh(y - height / 2, asia["rice_dev"] * 100, height, color=BLUE, label="米食指數（日本為基準）")
    ax.set_yticks(y, asia["zh"])
    ax.axvline(0, color=INK, lw=1.2)
    ax.set_xlim(-95, 160)
    ax.legend(loc="lower right", fontsize=13, **legend)
    save(fig, "fig5_rice_vs_big_mac")

    delta = asia[asia["country_code"] != "JPN"].sort_values("delta", ascending=False)  # 日本是基準國，不列入
    values = delta["delta"] * 100
    fig, ax = new_axes("Δ（百分點）= |米食指數偏離| − |大麥克指數偏離|")
    ax.barh(delta["zh"], values, color=[BLUE if v < 0 else ORANGE for v in values], height=0.66)
    for i, v in enumerate(values):
        label(ax, v, i)
    ax.axvline(0, color=INK, lw=1.2)
    ax.set_xlim(-155, 110)
    ax.legend(handles=[Patch(color=BLUE, label="米食指數較準"), Patch(color=ORANGE, label="大麥克指數較準")],
              loc="lower left", fontsize=13, **legend)
    save(fig, "fig6_delta")

    fig, ax = new_axes("人均家庭消費支出（PPP 美元，對數刻度）", grid="both")
    for is_rice, color, name in ((False, GRAY, "其他地區"), (True, BLUE, "米食文化區")):
        part = df[df["rice_culture"] == is_rice]
        ax.scatter(part["spending"], part["mac_dev"] * 100, s=70, color=color, edgecolor="white", label=name, zorder=3)
    fit = stats.linregress(np.log10(df["spending"]), df["mac_dev"])
    line = np.linspace(np.log10(df["spending"].min()), np.log10(df["spending"].max()), 50)
    ax.plot(10**line, (fit.intercept + fit.slope * line) * 100, color=INK, lw=2, label="迴歸線")
    for _, row in df[df["rice_culture"]].iterrows():
        ax.annotate(row["zh"], (row["spending"], row["mac_dev"] * 100), xytext=(8, 4),
                    textcoords="offset points", fontsize=11)
    ax.axhline(0, color="#7A8699", lw=1, ls="--")
    ax.set_xscale("log")
    ax.set_xticks([5000, 10000, 20000, 40000], ["5,000", "10,000", "20,000", "40,000"])
    ax.minorticks_off()
    ax.set_ylabel("大麥克指數偏離（%）", fontsize=13)
    ax.legend(loc="upper right", fontsize=13, **legend)
    save(fig, "fig7_income")

    y = np.arange(len(bases))
    fig, ax = new_axes("相對 ICP PPP 的偏離（%）；縱軸為基準國")
    ax.barh(y + height / 2, bases["median"], height, color=BLUE, label="偏離中位數（整體偏高或偏低）")
    ax.barh(y - height / 2, bases["mean_abs"], height, color=LIGHT_BLUE, label="平均絕對偏離（平均誤差）")
    for i, row in bases.iterrows():
        label(ax, row["median"], i + height / 2, 10.5)
        ax.text(row["mean_abs"] + 3, i - height / 2, f"{row['mean_abs']:.1f}", va="center", fontsize=10.5, color=MUTED)
    ax.set_yticks(y, bases["zh"])
    ax.axvline(0, color=INK, lw=1.2)
    ax.set_xlim(-85, 225)
    ax.legend(loc="upper right", fontsize=12, **legend)
    save(fig, "fig8_base_country")


def main() -> None:
    df = load()
    asia = df[df["rice_culture"] & df["rice_dev"].notna()]
    bases = rebase(asia)
    check(df, asia, bases)
    OUT.mkdir(parents=True, exist_ok=True)
    setup_style()
    draw(df, asia, bases)
    print(f"圖片已輸出到 {OUT.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
