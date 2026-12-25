import { useState } from "react";
import type { View } from "../../../common/types.ts";
import { useRoomNow } from "../../hooks/useRoomNow.ts";
import { confirm } from "../../util/confirm.tsx";
import { useLocal } from "../../util/local.ts";
import { showNotification } from "../../util/showNotification.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useKeepsLeagueMoving } from "../../util/whoMay.ts";
import { formatWhen } from "../../components/AutoPlayScheduleTable.tsx";

// The draft of a league with a server of its own, under its picks: how long
// there is, and for whoever runs it, what they can do about it.

type Night = NonNullable<View<"draft">["night"]>;

const twoDigits = (n: number) => String(n).padStart(2, "0");
const countdown = (ms: number) => {
	const s = Math.max(0, Math.ceil(ms / 1000));
	const h = Math.floor(s / 3600);
	const minutes = Math.floor((s % 3600) / 60);
	return h > 0
		? `${h}:${twoDigits(minutes)}:${twoDigits(s % 60)}`
		: `${minutes}:${twoDigits(s % 60)}`;
};

const useTimeText = ({ held, stepKey }: Night) => {
	const { mpAutoPlay } = useLocal(["mpAutoPlay"]);
	// (What auto play last said may be of the pick before.)
	const step =
		mpAutoPlay?.enabled && mpAutoPlay.step?.key === stepKey
			? mpAutoPlay.step
			: undefined;
	const now = useRoomNow(step !== undefined);
	if (held === "paused") {
		return "Paused";
	}
	if (held === "start") {
		return step ? `Starts ${formatWhen(step.till)}` : "Not started yet";
	}
	if (!step) {
		return;
	}
	return step.opens !== undefined && step.opens > now
		? `Clock stopped till ${formatWhen(step.opens)}`
		: `${countdown(step.till - now)} left`;
};

export const DraftNight = ({
	night,
	anyMade,
	onClockAbbrev,
	picking,
	setPicking,
}: {
	night: Night;
	anyMade: boolean;
	onClockAbbrev: string | undefined;
	// Making a pick for a team, or about to.
	picking: boolean;
	setPicking: (picking: boolean) => void;
}) => {
	const { mpAutoPlay } = useLocal(["mpAutoPlay"]);
	const runsIt = useKeepsLeagueMoving();
	const [asking, setAsking] = useState(false);
	const text = useTimeText(night);
	const { held } = night;

	const ask = async (run: () => Promise<unknown>) => {
		setAsking(true);
		try {
			await run();
		} catch (error) {
			showNotification({ type: "error", text: error.message });
		}
		setAsking(false);
	};

	if (text === undefined && !runsIt) {
		return null;
	}
	return (
		<div className="d-flex flex-wrap align-items-center gap-2">
			{text === undefined ? null : <b>{text}</b>}
			{runsIt ? (
				<div className="btn-group">
					<button
						type="button"
						className="btn btn-xs btn-light-bordered"
						disabled={asking}
						onClick={() =>
							ask(() => toWorker("main", "draftPause", held === undefined))
						}
					>
						{held === "start"
							? "Start draft"
							: held === "paused"
								? "Resume"
								: "Pause"}
					</button>
					{mpAutoPlay?.enabled ? (
						<button
							type="button"
							className="btn btn-xs btn-light-bordered"
							disabled={asking}
							title={
								held === "start"
									? "Start a day later"
									: "Give this pick its time once more"
							}
							onClick={() =>
								ask(() => toWorker("main", "giveMoreTime", night.stepKey))
							}
						>
							More time
						</button>
					) : null}
					{held === "start" ? null : (
						<button
							type="button"
							className="btn btn-xs btn-light-bordered"
							disabled={asking}
							onClick={() => setPicking(!picking)}
						>
							{picking ? "Cancel" : `Pick for ${onClockAbbrev ?? "team"}`}
						</button>
					)}
					{anyMade ? (
						<button
							type="button"
							className="btn btn-xs btn-light-bordered"
							disabled={asking}
							title="Take back the last pick, and pause the draft"
							onClick={async () => {
								if (
									await confirm("Take back the last pick?", {
										okText: "Take back",
									})
								) {
									await ask(() =>
										toWorker("main", "draftTakeBack", night.lastPid),
									);
								}
							}}
						>
							Take back
						</button>
					) : null}
				</div>
			) : null}
		</div>
	);
};
