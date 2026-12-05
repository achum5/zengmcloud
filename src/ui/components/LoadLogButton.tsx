import { useEffect, useState } from "react";
import { copyToClipboard } from "../util/copyToClipboard.ts";
import { showNotification } from "../util/showNotification.ts";
import {
	loadLogDeviceInfo,
	loadLogText,
	useLoadLog,
	type LoadLog,
} from "../util/loadLog.ts";

// A day: an old failure isn't worth offering any more.
const recent = (log: LoadLog) => Date.now() - log.started < 24 * 60 * 60 * 1000;

// The database upgrade started and hasn't been saved yet: it builds its new
// indexes over every saved box score and player, which takes minutes in a big
// league, and closing the app starts it over.
const upgrading = (log: LoadLog) =>
	log.lines.some((line) => / upgrade \d+ -> \d+$/.test(line)) &&
	!log.lines.some((line) => /upgrade (saved|aborted|failed)/.test(line));

// How long a league may take to open before Copy log is offered.
const SLOW_MS = 8000;

const CopyButton = ({ log }: { log: LoadLog }) => {
	const [deviceInfo, setDeviceInfo] = useState<string[]>([]);
	useEffect(() => {
		let cancelled = false;
		void loadLogDeviceInfo(log.lid).then((info) => {
			if (!cancelled) {
				setDeviceInfo(info);
			}
		});
		return () => {
			cancelled = true;
		};
	}, [log.lid]);

	return (
		<button
			className="btn btn-light-bordered btn-sm"
			onClick={async () => {
				// (Written right in the tap: Safari allows the clipboard only then.)
				if (await copyToClipboard(loadLogText(log, deviceInfo))) {
					showNotification({ type: "success", text: "Copied" });
				}
			}}
		>
			Copy log
		</button>
	);
};

// On the dashboard: while a league is slow to open, or when the last open
// never finished or failed.
export const LoadLogButton = ({ loading }: { loading: boolean }) => {
	const log = useLoadLog();
	const [slow, setSlow] = useState(false);

	useEffect(() => {
		if (!loading) {
			setSlow(false);
			return;
		}
		const timeout = setTimeout(() => {
			setSlow(true);
		}, SLOW_MS);
		return () => {
			clearTimeout(timeout);
		};
	}, [loading]);

	const stuck = loading && slow && log !== undefined;
	const lastBad =
		!loading &&
		log !== undefined &&
		recent(log) &&
		(log.finished === undefined || log.finished.startsWith("error"));
	if (!log || (!stuck && !lastBad)) {
		return null;
	}

	return (
		<div className="d-flex align-items-center gap-2 mb-3">
			<span className="text-body-secondary">
				{stuck
					? upgrading(log)
						? "Updating league data, keep the app open"
						: "Still loading"
					: "Last league didn't open"}
			</span>
			<CopyButton log={log} />
		</div>
	);
};

// On the error page of a league that failed to open.
export const LoadLogErrorButton = () => {
	const log = useLoadLog();
	if (!log) {
		return null;
	}
	return <CopyButton log={log} />;
};
