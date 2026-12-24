import { useState } from "react";
import { confirm } from "../util/confirm.tsx";
import { useLocal } from "../util/local.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";

// The league's news in the friends' own Discord server
// (worker/core/sync/discord.ts), set up on the league's Multiplayer page.

// The link, and the button that tries it out.
const Webhook = ({ button }: { button: string }) => {
	const [text, setText] = useState("");
	const [sending, setSending] = useState(false);
	return (
		<form
			onSubmit={async (event) => {
				event.preventDefault();
				setSending(true);
				try {
					await toWorker("main", "connectDiscord", text);
				} catch (error) {
					showNotification({
						type: "error",
						text: error.message,
						persistent: true,
					});
				}
				setSending(false);
			}}
		>
			<label className="form-label" htmlFor="discord-link">
				Webhook URL
			</label>
			<div className="input-group">
				<input
					id="discord-link"
					className="form-control"
					type="text"
					autoComplete="off"
					autoCapitalize="off"
					spellCheck={false}
					placeholder="https://discord.com/api/webhooks/…"
					value={text}
					onChange={(event) => {
						setText(event.target.value);
					}}
				/>
				<button
					type="submit"
					className="btn btn-primary"
					disabled={sending || text.trim() === ""}
				>
					{sending ? (
						<span
							className="spinner-border spinner-border-sm"
							role="status"
							aria-label="Checking the link"
						/>
					) : (
						button
					)}
				</button>
			</div>
		</form>
	);
};

const CopyWebhook = () => (
	<>
		<li className="mb-2">
			Click the gear next to the channel and go to{" "}
			<b>Integrations &gt; Webhooks</b>.
		</li>
		<li className="mb-2">
			Click <b>New Webhook</b>, click the webhook that shows up, and click{" "}
			<b>Copy Webhook URL</b>.
		</li>
		<li>Paste it here.</li>
	</>
);

const SetUp = () => (
	<>
		<p>You need Discord on a computer for this. It takes about a minute.</p>
		<ol className="ps-3">
			<li className="mb-2">
				In your Discord server, make a new channel. Pick <b>Forum</b> as its
				type, and call it whatever you want, like "league".
			</li>
			<CopyWebhook />
		</ol>
		<Webhook button="Turn on" />
		<p className="mt-2 mb-0 text-body-secondary small">
			Anybody in your league could use this link to post in that channel, so
			don't use a channel you already have.
		</p>
	</>
);

const TurnOff = () => (
	<button
		type="button"
		className="btn btn-secondary"
		onClick={async () => {
			const sure = await confirm(
				"Stop posting your league's news in Discord? What's already there stays.",
				{ okText: "Turn off" },
			);
			if (sure) {
				await toWorker("main", "disconnectDiscord", undefined);
			}
		}}
	>
		Turn off
	</button>
);

export const DiscordPosts = () => {
	const { mpRoom } = useLocal(["mpRoom"]);
	const [open, setOpen] = useState(false);
	const [adding, setAdding] = useState(false);
	const discord = mpRoom?.discord;
	if (!discord) {
		return null;
	}
	const { forum, channel, lost } = discord;

	return (
		<div className="mt-4">
			<h2>Discord</h2>
			{lost ? (
				<p>
					<b className="text-danger">
						Discord doesn't know your webhook any more, so nothing gets posted
						there!
					</b>{" "}
					Somebody probably deleted it. Make a new one to turn it back on.
				</p>
			) : null}
			{forum ? (
				<>
					<p>
						<b className="text-success">Discord is on.</b> Your forum has a post
						called Results, which gets the league's news, a post with the
						standings, and a post for every team. Players get their own the
						first time there's news about them.
					</p>
					<p>
						Open the ones you like and click <b>Follow</b>, and Discord notifies
						you every time there's something new. Follow your own team, and you
						also hear when the league is waiting on you.
					</p>
					<p>
						It all comes from the game itself, so it gets posted while somebody
						in the league has the game open.
					</p>
				</>
			) : channel ? (
				<p>
					<b className="text-success">Discord is on.</b> Your league's news gets
					posted in your channel, while somebody in the league has the game
					open. For a post for every team and player that people can follow,
					make a channel of the type <b>Forum</b>, and paste its webhook here
					too.
				</p>
			) : lost ? null : (
				<p>
					Are you and your friends on Discord? Here you can have the game post
					your league's news in your server: scores, trades, injuries, draft
					picks, and standings that stay up to date. Everybody can follow the
					teams and players they like and get notified. It's free, and there's
					no bot to add.
				</p>
			)}
			{forum && channel ? null : forum || channel ? (
				adding ? (
					<div className="mb-3">
						<ol className="ps-3">
							<li className="mb-2">
								In your Discord server, make a new channel
								{forum ? "" : ", and pick Forum as its type"}.
							</li>
							<CopyWebhook />
						</ol>
						<Webhook button="Add" />
					</div>
				) : (
					<button
						type="button"
						className="btn btn-secondary me-2"
						onClick={() => {
							setAdding(true);
						}}
					>
						{forum ? "Post in a normal channel too" : "Add a forum"}
					</button>
				)
			) : open || lost ? (
				<SetUp />
			) : (
				<button
					type="button"
					className="btn btn-secondary"
					onClick={() => {
						setOpen(true);
					}}
				>
					Set up Discord
				</button>
			)}
			{forum || channel ? <TurnOff /> : null}
		</div>
	);
};
