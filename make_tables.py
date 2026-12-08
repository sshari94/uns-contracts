"""Write LaTeX fragments (results.tex, overhead.tex, abstract numbers) from the JSON results."""
import json
import sys

R = sys.argv[1] if len(sys.argv) > 1 else "../results/"
P = sys.argv[2] if len(sys.argv) > 2 else "../paper/"
det = json.load(open(R + "detection.json"))
NAMES = ["protobuf-schema", "typed-registry", "contracts-authored", "contracts-learned"]
HDR = ["Protobuf schema", "Typed registry", "Contract (authored)", "Contract (learned)"]
LABEL = {"type_change": "type change", "rename_on_rebirth": "rename on rebirth", "missing_in_birth": "missing in birth",
         "unit_change_declared": "unit change, declared", "unit_change_silent": "unit change, silent",
         "alias_reuse": "alias reuse", "frozen_value": "frozen value", "out_of_range": "out of range",
         "counter_reset": "counter reset", "seq_gap": "sequence gap", "clock_skew": "clock skew",
         "rate_drop": "rate drop"}
ORDER = ["type_change", "rename_on_rebirth", "missing_in_birth", "unit_change_declared", "unit_change_silent",
         "alias_reuse", "frozen_value", "out_of_range", "counter_reset", "seq_gap", "clock_skew", "rate_drop"]


def cell(v):
    if v["rate"] == 0:
        return "--"
    lat = v["median_latency_s"]
    return f"{v['rate']*100:.0f}\\% / {lat:.1f}"


lines = []
lines.append(r"""\subsection{Detection}
Table~\ref{tab:detection} gives, for every fault and checker, the share of the 20 trials in which the fault was detected and the median latency from fault onset to the first alert. The rule that fired first is listed for the contract checker; it was the same in every trial and for both contract variants.

\begin{table}[t]
\centering
\small
\caption{Detection rate over 20 trials and median detection latency in seconds (reporting period 1\,s). ``--'': never detected. The unchecked pipeline (no checker) detects nothing and is omitted.}\label{tab:detection}
\resizebox{\textwidth}{!}{%
\begin{tabular}{@{}lccccl@{}}
\toprule
Fault & """ + " & ".join(HDR) + r""" & First rule \\
\midrule""")
counts = {n: 0 for n in NAMES}
for k in ORDER:
    v = det["faults"][k]
    for n in NAMES:
        counts[n] += v[n]["rate"] == 1.0
    rule = next(iter(v["contracts-authored"]["rules"]), "--")
    lines.append(f"{LABEL[k]} & " + " & ".join(cell(v[n]) for n in NAMES) + f" & \\emph{{{rule}}} \\\\")
lines.append(r"\midrule")
lines.append("Faults detected in all trials & " + " & ".join(f"{counts[n]} of 12" for n in NAMES) + r" & \\")
fa = {n: det["clean"][n] for n in NAMES}
lines.append("False alarms per device-hour & " + " & ".join(f"{fa[n]['alerts_per_device_hour']:.2f}" for n in NAMES) + r" & \\")
lines.append(r"""\bottomrule
\end{tabular}}
\end{table}
""")
open(P + "results_detection.tex", "w").write("\n".join(lines))
print(counts, {n: fa[n] for n in NAMES})

# ---- severity sweep ----
import glob
sw = {"rescale": {}, "drift": {}, "clean": {}}
for f in sorted(glob.glob(R + "sweep_*.json")) or [R + "sweep.json"]:
    d = json.load(open(f))
    sw["rescale"].update(d["rescale"]); sw["drift"].update(d["drift"])
    if d.get("clean"):  # noqa
        sw["clean"] = d["clean"]
    cfg = d["config"]
sw["config"] = cfg
json.dump(sw, open(R + "sweep.json", "w"), indent=1)
CN = ["authored"] + [f"learned-m{m}" for m in cfg["margins"]]
CH = ["Authored"] + [f"$m={m:g}$" for m in cfg["margins"]]


def scell(v):
    if v["rate"] == 0:
        return "--"
    lat = v["median_latency_s"]
    lat = f"{lat:.0f}" if lat >= 10 else f"{lat:.1f}"
    return f"{v['rate']*100:.0f}/{lat}"


L = [r"""\begin{table}[t]
\centering
\small
\caption{Severity sweep on \texttt{Pressure} (nominal 6\,bar, physical range 0--12\,bar): detection rate in \% over 10 trials / median latency in seconds, for the authored contract and for learned contracts with range margin $m$ (fraction of the observed span). The last row gives false alarms per device-hour on 20 fault-free device-hours.}\label{tab:sweep}
\resizebox{\textwidth}{!}{%
\begin{tabular}{@{}l""" + "c" * len(CN) + r"""@{}}
\toprule
 & """ + " & ".join(CH) + r""" \\
\midrule
\multicolumn{""" + str(len(CN) + 1) + r"""}{@{}l}{\emph{Rescale: values jump to factor $\times$ nominal, unit unchanged}} \\"""]
for p in sorted(sw["rescale"], key=float):
    L.append(f"$\\times{float(p):g}$ & " + " & ".join(scell(sw["rescale"][p][n]) for n in CN) + r" \\")
L.append(r"\multicolumn{" + str(len(CN) + 1) + r"}{@{}l}{\emph{Drift: set point moves by $r$ noise standard deviations per minute}} \\")
for p in sorted(sw["drift"], key=float):
    L.append(f"$r={float(p):g}$ & " + " & ".join(scell(sw["drift"][p][n]) for n in CN) + r" \\")
L.append(r"\midrule")
if sw["clean"]:
    L.append("False alarms / device-hour & " + " & ".join(f"{sw['clean'][n]:.2f}" for n in CN) + r" \\")
L.append(r"""\bottomrule
\end{tabular}}
\end{table}
""")
open(P + "results_sweep.tex", "w").write("\n".join(L))
