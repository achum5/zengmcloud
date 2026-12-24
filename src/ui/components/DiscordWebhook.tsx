import { useState } from "react";
import { useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";
import { ActionButton } from "./ActionButton.tsx";
import { DiscordHelp } from "./MultiplayerHelp.tsx";

// The league's news in the friends' own Discord server
// (worker/core/sync/discord.ts): the webhook it goes to.
export const DiscordWebhook = () => {
	const { mpRoom } = useLocal(["mpRoom"]);
	const [text, setText] = useState("");
	const [sending, setSending] = useState(false);
	const [error, setError] = useState<string | undefined>();
	const discord = mpRoom?.discord;
	if (!discord) {
		return null;
	}

	const { url } = discord;
	const problem =
		error ??
		(discord.lost ? "Discord doesn't know this webhook anymore." : undefined);

	return (
		<form
			className="mb-3"
			onSubmit={async (event) => {
				event.preventDefault();
				setSending(true);
				setError(undefined);
				try {
					if (url === undefined) {
						await toWorker("main", "connectDiscord", text);
						setText("");
					} else {
						await toWorker("main", "disconnectDiscord", undefined);
					}
				} catch (error) {
					setError(error.message);
				}
				setSending(false);
			}}
		>
			<label className="form-label" htmlFor="discord-webhook">
				Discord webhook URL
			</label>
			<DiscordHelp />
			<div className="input-group">
				<input
					id="discord-webhook"
					className={`form-control${problem === undefined ? "" : " is-invalid"}`}
					type="text"
					autoComplete="off"
					autoCapitalize="off"
					spellCheck={false}
					readOnly={url !== undefined}
					value={url ?? text}
					onChange={(event) => {
						setText(event.target.value);
						setError(undefined);
					}}
				/>
				<ActionButton
					type="submit"
					variant={url === undefined ? "primary" : "secondary"}
					disabled={url === undefined && text.trim() === ""}
					processing={sending}
					processingText=""
				>
					{url === undefined ? "Connect" : "Disconnect"}
				</ActionButton>
			</div>
			{problem === undefined ? null : (
				<div className="text-danger mt-1">{problem}</div>
			)}
			<div className="form-text">
				Posts scores, trades, injuries, and standings to your Discord server.
			</div>
		</form>
	);
};
