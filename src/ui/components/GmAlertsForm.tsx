import { useState } from "react";
import { isGm } from "../../common/leaguePeople.ts";
import {
	FIRST_PICKS_AWAY,
	PICKS_AWAY,
	readDiscordId,
	type GmAlerts,
} from "../../common/gmAlerts.ts";
import type { MpRoom } from "../../common/onlineLeague.ts";
import { useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";
import { ActionButton } from "./ActionButton.tsx";
import { DiscordIdHelp, DraftAlertsHelp } from "./MultiplayerHelp.tsx";

const FIRST: GmAlerts = { picksAway: [...FIRST_PICKS_AWAY] };

// What this device's GM wants to be told (common/gmAlerts.ts).
export const GmAlertsForm = ({ mpRoom }: { mpRoom: MpRoom }) => {
	const { mpPart, mpSyncServer, userTid, userTids } = useLocal([
		"mpPart",
		"mpSyncServer",
		"userTid",
		"userTids",
	]);
	const tid = mpSyncServer
		? mpPart && isGm(mpPart)
			? mpPart.team!.tid
			: undefined
		: userTids.includes(userTid)
			? userTid
			: undefined;
	const saved =
		(tid === undefined ? undefined : mpRoom.gms[tid]?.alerts) ?? FIRST;
	// (Of the team it was typed for.)
	const [typed, setTyped] = useState<{
		tid?: number;
		picksAway?: number[];
		discordId?: string;
	}>({});
	const [saving, setSaving] = useState(false);
	const [error, setError] = useState<string | undefined>();
	if (tid === undefined) {
		return null;
	}

	const mine = typed.tid === tid ? typed : {};
	const picksAway = mine.picksAway ?? saved.picksAway;
	const text = mine.discordId ?? saved.discordId ?? "";
	const discordId = readDiscordId(text);
	const wrongId = text.trim() !== "" && discordId === undefined;
	const type = (change: Partial<typeof typed>) => {
		setTyped({ ...mine, ...change, tid });
		setError(undefined);
	};

	return (
		<form
			className="mb-3"
			onSubmit={async (event) => {
				event.preventDefault();
				if (wrongId) {
					setError("That's not a Discord user ID. It's a long number.");
					return;
				}
				setSaving(true);
				setError(undefined);
				try {
					await toWorker("main", "setGmAlerts", {
						picksAway,
						...(discordId === undefined ? {} : { discordId }),
					});
				} catch (error) {
					setError(error.message);
				}
				setSaving(false);
			}}
		>
			<fieldset className="mb-3">
				<legend className="form-label fs-6 mb-2 float-none">
					Draft alerts
					<DraftAlertsHelp />
				</legend>
				{PICKS_AWAY.map((n) => (
					<div key={n} className="form-check form-check-inline">
						<input
							id={`picks-away-${n}`}
							className="form-check-input"
							type="checkbox"
							checked={picksAway.includes(n)}
							onChange={(event) => {
								type({
									picksAway: PICKS_AWAY.filter((other) =>
										other === n
											? event.target.checked
											: picksAway.includes(other),
									),
								});
							}}
						/>
						<label className="form-check-label" htmlFor={`picks-away-${n}`}>
							{n}
						</label>
					</div>
				))}
				<div className="form-text">
					How many picks away you get told, besides when you're on the clock.
				</div>
			</fieldset>
			{mpRoom.hasDiscord || saved.discordId !== undefined ? (
				<div className="mb-3">
					<label className="form-label" htmlFor="discord-id">
						Your Discord user ID
					</label>
					<DiscordIdHelp />
					<input
						id="discord-id"
						className="form-control"
						type="text"
						inputMode="numeric"
						autoComplete="off"
						value={text}
						onChange={(event) => {
							type({ discordId: event.target.value });
						}}
					/>
					<div className="form-text">
						Discord mentions you when your pick is close or the league waits for
						you.
					</div>
				</div>
			) : null}
			<ActionButton
				type="submit"
				variant="secondary"
				processing={saving}
				disabled={
					JSON.stringify([picksAway, text.trim()]) ===
					JSON.stringify([saved.picksAway, saved.discordId ?? ""])
				}
			>
				Save
			</ActionButton>
			{error === undefined ? null : (
				<div className="text-danger mt-1">{error}</div>
			)}
		</form>
	);
};
