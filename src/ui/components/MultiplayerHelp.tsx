import { HelpPicture } from "./HelpPicture.tsx";
import { HelpPopover } from "./HelpPopover.tsx";

const MAX_WIDTH = 400;

// What the setup (public/multiplayer_setup.py) says in Cloud Shell, word for
// word. MultiplayerHelp.test.ts checks that it still does.
export const SETUP_SAYS = {
	terms: "Google wants you to agree to its terms first.",
	card: "Google wants a card for the server.",
	trial: "Google starts new accounts on a free trial",
	firebase: "Firebase wants you to agree to its terms first.",
	done: "All done. Your server is ready. Its name is:",
};

export const CLOUD_SHELL =
	"https://shell.cloud.google.com/?hl=en&show=terminal";

const CloudShellLink = () => (
	<a href={CLOUD_SHELL} target="_blank" rel="noopener noreferrer">
		Google Cloud Shell
	</a>
);

const JoinPicture = () => (
	<HelpPicture
		name="join"
		alt="The Join League page, with a team, a name and the Join League button"
	/>
);

// `typed`: on a phone, where the command can't be pasted.
export const SetupHelp = ({ typed }: { typed: boolean }) => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="Setup command">
		<p>
			This makes a server for your multiplayer leagues, in your own Google
			account. You only do it once, and your friends don't have to do it at all.
			You need a Google account and a credit card.
			{typed
				? " It's easier on a computer, but it works on a phone too."
				: null}
		</p>
		<ol className="ps-3">
			{typed ? null : (
				<li className="mb-2">Click "Copy" next to the command.</li>
			)}
			<li className="mb-2">
				Open <CloudShellLink /> and sign in to your Google account. If Google
				shows a welcome message or its terms, agree and continue. After a while,
				you see this:
				<img
					alt="Google Cloud Shell, a black window that says Welcome to Cloud Shell"
					className="d-block border rounded mt-1 mw-100"
					src="/img/help/cloud-shell.webp"
				/>
			</li>
			<li className="mb-2">
				{typed ? (
					<>
						Tap the black window, type the command exactly as it's shown, and
						press return. On an iPhone, the <code>|</code> is under 123 and then
						#+=.
					</>
				) : (
					<>
						Click in the black window, paste the command (Ctrl+V, or Cmd+V on a
						Mac), and press Enter.
					</>
				)}
			</li>
			<li className="mb-2">
				If Google asks you to authorize Cloud Shell, click "Authorize".
			</li>
			<li className="mb-2">
				The rest happens by itself, except when Google needs something from you.
				Then you see one of these messages with a link. Open the link, do what
				it says below, and go back to Cloud Shell.
				<ul className="ps-3 mt-1">
					<li>
						"{SETUP_SAYS.terms}" Agree to the terms, then press Enter in Cloud
						Shell.
					</li>
					<li>
						"{SETUP_SAYS.card}" Pick your country and enter your card, then
						press Enter in Cloud Shell. To check the card, Google may hold up to
						$1 on it for a while.
					</li>
					<li>
						"{SETUP_SAYS.trial}..." Click "Activate" at the top of the page, and
						again in the box that opens. Then type <code>done</code> in Cloud
						Shell and press Enter. If you skip this, your server stops after 90
						days.
					</li>
					<li>
						"{SETUP_SAYS.firebase}" Agree to the terms, then press Enter in
						Cloud Shell.
					</li>
				</ul>
			</li>
			<li>
				After a few minutes, you see this, with your own server's name:
				<pre
					className="border rounded p-2 my-1"
					style={{ whiteSpace: "pre-wrap" }}
				>
					{SETUP_SAYS.done}
					{"\n\n    bbgm-k3m9w2p7qd-h4m6n8rt"}
				</pre>
				Click the link below it to come back here with the server filled in, or
				enter the name yourself under "Server". It turns green:
				<HelpPicture
					name="server"
					alt="The Server field with a name in it and a green check mark"
				/>
			</li>
		</ol>
		<p>
			If it stops with an error, run the same command again. It continues where
			it stopped.
		</p>
	</HelpPopover>
);

// What goes with the costs on the Multiplayer Server page.
export const MonthHelp = () => (
	<HelpPopover className="ms-1" title="This month">
		<p>
			Google only charges for what goes over the free part. All of your leagues
			together count, also when a league plays by itself with auto play.
		</p>
		<p>
			This is an estimate, a few minutes behind. It assumes you use nothing else
			on the same Google billing account. "Google bill" shows what Google
			charges.
		</p>
		<p>
			The server stops for some hours before it reaches the limit. The free part
			counts towards the limit too, so you normally pay less than that.
		</p>
		<p className="mb-0">
			To never pay anything again, use "Delete server" and then "Shut down" at
			Google. That ends every league on it, so delete those here first.
		</p>
	</HelpPopover>
);

export const ServerHelp = () => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="Server">
		<p>
			A multiplayer league is simmed by a server in your own Google account, so
			it keeps going when nobody has the game open.
		</p>
		<p>
			If you don't have a server yet, make one with the setup command. If you
			do, enter its name here. One server is enough for all of your leagues, on
			all of your devices. If you forgot the name, run the setup command again
			and it shows you the same one.
		</p>
		<p>
			Google wants a credit card for it, but a league normally stays within
			what's free. You get an email if it ever costs $1. Before it costs $5 in a
			month, it stops for some hours and comes back by itself, with nothing
			lost. The status at the top says when, like "Server back at 3:00 AM".
		</p>
		<p>
			To see its leagues and what it costs, go to Tools &gt; Multiplayer Server.
		</p>
		<p className="mb-1">When the server is filled in:</p>
		<ol className="ps-3">
			<li className="mb-2">
				Create your league. It's uploaded, and then you see your league link:
				<HelpPicture
					name="league-link"
					alt="The League link field with its Copy button"
				/>
			</li>
			<li className="mb-2">
				Send that link to your friends. They don't need a server or a credit
				card. They open the link, pick a team, and join:
				<JoinPicture />
			</li>
			<li>
				Play. You're the commissioner, so you decide when the league sims, with
				the Play menu or the Auto Play Scheduler. Everybody else runs their own
				team.
			</li>
		</ol>
		<p>
			To get rid of the server, delete its project in{" "}
			<a
				href="https://console.cloud.google.com/cloud-resource-manager"
				target="_blank"
				rel="noopener noreferrer"
			>
				Google Cloud
			</a>
			. That ends every league on it.
		</p>
	</HelpPopover>
);

export const LeagueLinkHelp = ({ hasServer }: { hasServer: boolean }) => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="League link">
		<p className="mb-1">To get your friends in your league:</p>
		<ol className="ps-3">
			<li className="mb-2">
				Click "Copy" and send them the link. It's the same link for everybody.
			</li>
			<li className="mb-2">
				They open it, pick a team, and enter their name:
				<JoinPicture />
			</li>
			<li>
				They click "Join League". The league downloads, and they show up in the
				table on this page.
			</li>
		</ol>
		<p>
			The link keeps working, so people can join at any time. Anyone who has it
			can take a team that nobody runs, so only give it to people you want in
			your league.
		</p>
		{hasServer ? null : (
			<p>
				It also works for your own other devices. Open it there and pick the
				team you already have.
			</p>
		)}
	</HelpPopover>
);

export const YourLinkHelp = () => (
	<HelpPopover className="ms-1" title="Your link">
		<p className="mb-1">To play on another device, like your phone:</p>
		<ol className="ps-3">
			<li>Click "Copy" and send the link to yourself.</li>
			<li>Open it on the other device.</li>
			<li>Click "Join League". Your team is already picked.</li>
		</ol>
		<p>
			Keep this link somewhere safe. If you lose your device or clear your
			browser's data, it's how you get your team back. Without it, a
			commissioner has to remove you, and then you can pick your team again.
		</p>
		<p>Don't give it to anyone else. Your friends need the league link.</p>
	</HelpPopover>
);

export const CommissionerLinkHelp = () => (
	<HelpPopover className="ms-1" title="Commissioner link">
		<p>
			You're a commissioner because you made this league or opened this link.
			Only commissioners can:
		</p>
		<ul className="ps-3">
			<li>Sim, with the Play menu or the Auto Play Scheduler</li>
			<li>Remove GMs</li>
			<li>Change league settings and use God Mode</li>
			<li>Delete the league's cloud data, which ends it for everybody</li>
		</ul>
		<p>
			To make somebody else a commissioner, send them this link. If they're
			already in the league, they keep their team. You can't undo it, so only
			give it to people you trust.
		</p>
	</HelpPopover>
);

export const RewindHelp = () => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="Rewind">
		<p>
			This is for when something went wrong, like a day that was simmed too
			early. The league goes back to how it was, for everyone. Only
			commissioners can do it.
		</p>
		<ol className="ps-3">
			<li className="mb-2">
				Pick a save. The league is saved every day that something happens in it,
				and at the end of every season. Daily saves are kept for 30 days, and
				the others for good.
			</li>
			<li className="mb-2">Click "Rewind" and confirm.</li>
			<li>
				Everyone gets a message that you did it, and it's listed on this page:
				<HelpPicture
					name="rewind"
					alt="A table with when the league was rewound, by whom, to when, and an Undo button"
				/>
			</li>
		</ol>
		<p>
			Everything after that save is taken back: games, trades, signings, and the
			rest. Every GM keeps the team they have now.
		</p>
		<p>
			To take a rewind back, click "Undo". The league is saved right before
			every rewind, so everything comes back.
		</p>
	</HelpPopover>
);

export const DeviceSavesHelp = () => (
	<HelpPopover className="ms-1" title="Saves on this device">
		<p>
			Your device keeps its own copies of this league, from its last 3 days and
			its last 3 season ends.
		</p>
		<p>
			Pick one and click "Open" to open it as a new league that's only yours.
			That changes nothing in the multiplayer league, so you can look something
			up in it, or play on by yourself.
		</p>
	</HelpPopover>
);

export const JoinLinkHelp = () => (
	<HelpPopover className="ms-1" title="League link">
		<ol className="ps-3">
			<li className="mb-2">
				Ask somebody in the league for its link. They find it in their league,
				by opening the Tools menu and clicking "Multiplayer".
			</li>
			<li className="mb-2">
				Paste it here and click "Join". Or just open the link, that does the
				same thing.
			</li>
			<li>Pick your team, enter your name, and click "Join League".</li>
		</ol>
		<p>
			You don't need an account or a credit card. The league is then in your
			list of leagues, like any other.
		</p>
	</HelpPopover>
);

export const JoinTeamHelp = ({ hasServer }: { hasServer: boolean }) => (
	<HelpPopover className="ms-1" title="Pick your team">
		<p>
			You run this team, and the other teams are run by your friends or the AI.
			{hasServer ? " Teams that already have a GM aren't listed." : null}
		</p>
		<p>
			Already in this league on another device? {hasServer ? "Don't" : "Then"}{" "}
			{hasServer
				? 'pick a team here. On that device, open the Tools menu, click "Multiplayer", and copy "Your link". Then open that link on this device.'
				: 'pick the team you already have, under "Taken".'}
		</p>
	</HelpPopover>
);

export const DiscordHelp = () => (
	<HelpPopover
		className="ms-1"
		maxWidth={MAX_WIDTH}
		title="Discord webhook URL"
	>
		<p className="mb-1">
			You need a Discord server where you can manage channels. In Discord on a
			computer:
		</p>
		<ol className="ps-3">
			<li className="mb-2">
				In your server's list of channels, click the + next to "Text Channels".
				Choose "Forum", give it a name, and create it.
			</li>
			<li className="mb-2">
				Move your mouse over the new channel and click the gear ("Edit
				Channel").
			</li>
			<li className="mb-2">
				Go to Integrations &gt; Webhooks and create a new webhook.
			</li>
			<li className="mb-2">
				Click the new webhook, and then "Copy Webhook URL".
			</li>
			<li>Paste it here and click "Connect".</li>
		</ol>
		<p>
			The forum then gets a post with all results, one with the standings, and
			one for every team. Players get a post once there's news about them. To
			get notified about a team or a player, open the post in Discord and click
			"Follow".
		</p>
		<p>News is posted while somebody in the league has the game open.</p>
		<p>
			Keep the URL to yourself, because anyone who has it can post in that
			channel.
		</p>
	</HelpPopover>
);
