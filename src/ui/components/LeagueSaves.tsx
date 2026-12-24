import { useEffect, useState } from "react";
import {
	saveName,
	type DeviceSave,
	type OnlineSaves,
} from "../../common/onlineLeague.ts";
import { orderBy } from "../../common/utils.ts";
import { confirm } from "../util/confirm.tsx";
import { useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { relativeTime } from "../util/relativeTime.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";
import { ActionButton } from "./ActionButton.tsx";
import { HelpPopover } from "./HelpPopover.tsx";
import { ResponsiveTableWrapper } from "./ResponsiveTableWrapper.tsx";

const REWINDS_SHOWN = 5;

// One action at a time, and what went wrong with it.
const useRun = () => {
	const [running, setRunning] = useState(false);
	const run = async (action: () => Promise<unknown>) => {
		setRunning(true);
		try {
			await action();
		} catch (error) {
			showNotification({
				type: "error",
				text: error.message,
				persistent: true,
			});
		} finally {
			setRunning(false);
		}
	};
	return { running, run };
};

const PickSave = ({
	id,
	label,
	help,
	button,
	saves,
	running,
	onPick,
}: {
	id: string;
	label: string;
	help: string;
	button: string;
	saves: { id: string; at: number; text: string }[];
	running: boolean;
	onPick: (id: string) => void;
}) => {
	const [picked, setPicked] = useState("");
	const there = saves.some((save) => save.id === picked);

	return (
		<div className="mb-3">
			<label className="form-label" htmlFor={id}>
				{label}
				<HelpPopover className="ms-1" title={label}>
					{help}
				</HelpPopover>
			</label>
			<div className="input-group">
				<select
					id={id}
					className="form-select"
					value={there ? picked : ""}
					onChange={(event) => {
						setPicked(event.target.value);
					}}
				>
					<option value="" disabled />
					{orderBy(saves, "at", "desc").map((save) => (
						<option key={save.id} value={save.id}>
							{saveName(save)}
						</option>
					))}
				</select>
				<ActionButton
					variant="secondary"
					disabled={!there}
					processing={running}
					onClick={() => {
						onPick(picked);
					}}
				>
					{button}
				</ActionButton>
			</div>
		</div>
	);
};

// The league back to how it was, by a commissioner, for everybody to see.
export const Rewind = ({ saves, rewinds }: OnlineSaves) => {
	const { mpCommissioner } = useLocal(["mpCommissioner"]);
	const { running, run } = useRun();

	const rewind = async (to: { at: number; text: string }, id: string) => {
		const proceed = await confirm(
			`Rewind the league to ${saveName(to)} for everyone?`,
			{ okText: "Rewind" },
		);
		if (proceed) {
			await run(() => toWorker("main", "rewindLeague", id));
		}
	};

	const last = orderBy(rewinds, "at", "desc").slice(0, REWINDS_SHOWN);
	const undo = saves.find(({ id }) => id === last[0]?.undo);

	return (
		<>
			{mpCommissioner && saves.length > 0 ? (
				<PickSave
					id="online-rewind"
					label="Rewind"
					help="The league goes back to how it was then, for everyone. How it is now is saved first, so a rewind can be undone. Everyone sees who did it."
					button="Rewind"
					saves={saves}
					running={running}
					onPick={(id) => {
						void rewind(
							saves.find((save) => save.id === id)!,
							id,
						);
					}}
				/>
			) : null}
			{last.length > 0 ? (
				<ResponsiveTableWrapper nonfluid>
					<table className="table table-striped table-borderless table-sm align-middle">
						<thead>
							<tr>
								<th>Rewound</th>
								<th>By</th>
								<th>To</th>
								{mpCommissioner ? <th /> : null}
							</tr>
						</thead>
						<tbody>
							{last.map(({ at, by, to }, i) => (
								<tr key={at}>
									<td title={new Date(at).toLocaleString()}>
										{relativeTime(new Date(at))}
									</td>
									<td>{by}</td>
									<td className="text-wrap" title={saveName(to)}>
										{to.text}
									</td>
									{mpCommissioner ? (
										<td>
											{i === 0 && undo ? (
												<button
													type="button"
													className="btn btn-light-bordered btn-xs"
													disabled={running}
													onClick={() => {
														void rewind(undo, undo.id);
													}}
												>
													Undo
												</button>
											) : null}
										</td>
									) : null}
								</tr>
							))}
						</tbody>
					</table>
				</ResponsiveTableWrapper>
			) : null}
		</>
	);
};

// What this device has kept of the league itself.
export const DeviceSaves = () => {
	const { lid } = useLocal(["lid"]);
	const [saves, setSaves] = useState<DeviceSave[]>([]);
	const { running, run } = useRun();

	useEffect(() => {
		let left = false;
		void (async () => {
			const now =
				lid === undefined ? [] : await toWorker("main", "getDeviceSaves", lid);
			if (!left) {
				setSaves(now);
			}
		})();
		return () => {
			left = true;
		};
	}, [lid]);

	return saves.length > 0 ? (
		<PickSave
			id="device-saves"
			label="Saves on this device"
			help="A copy of the league from then, kept by this device. It opens as a new league of your own."
			button="Open"
			saves={saves}
			running={running}
			onPick={(id) => {
				void run(async () => {
					const now = await toWorker("main", "openDeviceSave", id);
					await realtimeUpdate([], `/l/${now}`, { otherLeague: true });
				});
			}}
		/>
	) : null;
};
