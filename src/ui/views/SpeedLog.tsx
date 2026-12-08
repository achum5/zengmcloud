import { useEffect, useRef, useState } from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { toWorker } from "../util/toWorker.ts";
import { copyToClipboard } from "../util/copyToClipboard.ts";
import { showNotification } from "../util/showNotification.ts";
import { logParts } from "../util/logParts.ts";

// The college speed log page (Tools > Speed Log, in a league running its
// college level): the speed log (worker/core/collegeLevel/speedLog.ts) to
// copy, in parts a phone can send.

type State = Awaited<ReturnType<typeof getState>>;
const getState = () => toWorker("main", "speedLogState", undefined);

const SpeedLog = () => {
	useTitleBar({ title: "Speed Log" });
	const [state, setState] = useState<State | undefined>();
	const [busy, setBusy] = useState(false);
	const logRef = useRef<HTMLPreElement>(null);

	useEffect(() => {
		let stopped = false;
		const refresh = async () => {
			const next = await getState();
			if (!stopped) {
				setState(next);
			}
		};
		void refresh();
		const id = setInterval(refresh, 2000);
		return () => {
			stopped = true;
			clearInterval(id);
		};
	}, []);

	const lines = state?.lines.length ?? 0;
	useEffect(() => {
		const el = logRef.current;
		if (el) {
			el.scrollTop = el.scrollHeight;
		}
	}, [lines]);

	if (!state) {
		return null;
	}

	const parts = logParts(state.lines);
	const copy = async (text: string) => {
		if (await copyToClipboard(text)) {
			showNotification({ type: "success", text: "Copied" });
		}
	};

	const clear = async () => {
		setBusy(true);
		try {
			setState(await toWorker("main", "speedLogClear", undefined));
		} finally {
			setBusy(false);
		}
	};

	return (
		<div style={{ maxWidth: 900 }}>
			<div className="d-flex flex-wrap gap-2 mb-2">
				{parts.length <= 1 ? (
					<button
						className="btn btn-secondary"
						disabled={lines === 0}
						onClick={() => copy(parts[0] ?? "")}
					>
						Copy log
					</button>
				) : (
					parts.map((text, i) => (
						<button
							key={i}
							className="btn btn-secondary"
							onClick={() => copy(text)}
							title={i === 0 ? "Newest" : undefined}
						>
							Copy log {i + 1}
						</button>
					))
				)}
				<button
					className="btn btn-light-bordered"
					disabled={busy || lines === 0}
					onClick={clear}
				>
					Clear
				</button>
			</div>
			<pre
				ref={logRef}
				className="border rounded p-2 mb-0"
				style={{
					maxHeight: "70vh",
					overflowY: "auto",
					whiteSpace: "pre-wrap",
					wordBreak: "break-word",
					fontSize: 12,
				}}
			>
				{lines > 0 ? state.lines.join("\n") : "No log yet"}
			</pre>
		</div>
	);
};

export default SpeedLog;
