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
		alt="The Join League page, with a name, a password and the Join League button"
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
				card. They open the link, enter their name, and join:
				<JoinPicture />
			</li>
			<li className="mb-2">
				Give everybody a team. Until then, they can only watch. In your league,
				open the Tools menu, click "Multiplayer", and click "Add" next to a
				team.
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

export const LeagueLinkHelp = ({ hasServer }: { hasServer: boolean }) =>
	hasServer ? (
		<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="League link">
			<p className="mb-1">To get your friends in your league:</p>
			<ol className="ps-3">
				<li className="mb-2">
					Click "Copy" and send them the link. It's the same link for everybody.
				</li>
				<li className="mb-2">
					They open it, enter their name, and click "Join League":
					<JoinPicture />
				</li>
				<li>
					They're a viewer now. They see everything in the league, but can't do
					anything in it. Give them a team under "Teams" on this page.
				</li>
			</ol>
			<p>
				You can post this link anywhere. Nobody gets a team or a role from it.
			</p>
		</HelpPopover>
	) : (
		<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="League link">
			<p className="mb-1">To get your friends in your league:</p>
			<ol className="ps-3">
				<li className="mb-2">
					Click "Copy" and send them the link. It's the same link for everybody.
				</li>
				<li className="mb-2">
					They open it, pick a team, and enter their name.
				</li>
				<li>
					They click "Join League". The league downloads, and they show up in
					the table on this page.
				</li>
			</ol>
			<p>
				The link keeps working, so people can join at any time. Anyone who has
				it can take a team that nobody runs, so only give it to people you want
				in your league.
			</p>
			<p>
				It also works for your own other devices. Open it there and pick the
				team you already have.
			</p>
		</HelpPopover>
	);

export const RolesHelp = () => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="Roles">
		<p>
			A role is what somebody may do for the league. It has nothing to do with
			having a team: you can have both, or only one of them.
		</p>
		<ul className="ps-3">
			<li className="mb-2">
				<b>Commissioner</b>: can do everything. There is one, and nobody can
				remove them. They can make somebody else the commissioner.
			</li>
			<li className="mb-2">
				<b>Co-commissioner</b>: can do everything the commissioner can, except
				change the roles and teams of the commissioner and the other
				co-commissioners, or delete the league.
			</li>
			<li className="mb-2">
				<b>Mod</b>: can sim, and can give teams to people and take them away.
				They can't rewind, change league settings, or use God Mode.
			</li>
			<li>Everybody else only runs their own team, if they have one.</li>
		</ul>
		<p>
			To change somebody's role, click their name. You can only do that for
			people below you. It works right away, on all of their devices.
		</p>
	</HelpPopover>
);

export const TeamsHelp = () => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="Teams">
		<ul className="ps-3">
			<li className="mb-2">
				<b>GM</b>: runs the team. A team has one GM. Teams without a GM are run
				by the AI.
			</li>
			<li className="mb-2">
				<b>Assistant GM</b>: sees what the GM sees, but can't make any moves. A
				team can have several.
			</li>
			<li>
				<b>Viewer</b>: anybody in the league with no team and no role. They see
				the league, and can't do anything in it.
			</li>
		</ul>
		<p className="mb-1">
			The commissioner, co-commissioners and mods can give somebody a team:
		</p>
		<ol className="ps-3">
			<li className="mb-2">Click "Add" next to the team.</li>
			<li className="mb-2">
				If they're a viewer in the league already, ask them for their ID, enter
				it, and click "Add".
			</li>
			<li>
				Or click "Create password" and send it to them. They enter it when they
				join, or later on this page.
			</li>
		</ol>
		<p>
			To change or remove somebody, click their name. A GM who is removed is a
			viewer again right away.
		</p>
	</HelpPopover>
);

export const TheirIdHelp = () => (
	<HelpPopover className="ms-1" title="Their ID">
		<p>
			Anybody can join with any name. If Bob tells you that he's joining,
			somebody else can join as Bob too. But no two people have the same ID, and
			it's only shown on their own device.
		</p>
		<p>
			So ask Bob for his ID where you know that it's really him, like in a
			direct message. He sees it when he opens the league, on the Multiplayer
			page. It's 5 letters and numbers.
		</p>
	</HelpPopover>
);

export const YourIdHelp = () => (
	<HelpPopover className="ms-1" title="Your ID">
		<p>
			Anybody can join with your name, but nobody else has your ID. That's how
			the commissioner knows which one is you.
		</p>
		<p>
			Send it to the commissioner or a mod yourself. Once they give you a team,
			you see it here right away. It isn't a secret: nobody can do anything with
			it but give you a team or a role.
		</p>
	</HelpPopover>
);

export const PasswordHelp = () => (
	<HelpPopover className="ms-1" title="Password">
		<p>
			The commissioner or a mod can send you a password instead, like K7MQ-2XPA.
			Enter it here and you have the team or role that it's for.
		</p>
		<p>A password works once and for 7 days. After that, ask for a new one.</p>
		<p>
			If you're the commissioner and lost your device, enter your server's name
			here. It starts with "bbgm-". If you forgot it, run the setup command
			again and it shows you the same one.
		</p>
	</HelpPopover>
);

export const JoinPasswordHelp = () => (
	<HelpPopover className="ms-1" title="Password">
		<p>
			You only need one to have a team or a role right away. The commissioner or
			a mod sends it to you, and it works once.
		</p>
		<p>
			Without a password, you're a viewer. You see everything in the league, and
			the commissioner can still give you a team later.
		</p>
		<p>
			Already in this league on another device? There, open the Tools menu,
			click "Multiplayer", and create a password under "Your other devices".
			Then enter it here.
		</p>
	</HelpPopover>
);

export const OtherDevicesHelp = () => (
	<HelpPopover className="ms-1" title="Your other devices">
		<p className="mb-1">To play on another device, like your phone:</p>
		<ol className="ps-3">
			<li>Click "Create password".</li>
			<li>Open the league link on the other device.</li>
			<li>Enter your name and the password, and click "Join League".</li>
		</ol>
		<p>
			You have the same team and role there. The password works once and for an
			hour. Don't give it to anyone else.
		</p>
		<p>
			If you lost a device, click "Sign out other devices". If you lost your
			only one, open the league link on your new device and ask the commissioner
			or a mod for your team again. If the league's server is yours, enter the
			server's name as the password instead.
		</p>
	</HelpPopover>
);

export const TimeLimitHelp = () => (
	<HelpPopover className="ms-1" title="Time limit">
		<p>
			How long the league waits for its GMs: to ready up, or to play their own
			playoff game. Then it goes on, and the game decides for whoever isn't
			ready, like it does for teams without a GM. It never trades for them.
		</p>
		<p>
			A GM who misses two in a row is away. The league doesn't wait for them
			until they do something in it again.
		</p>
		<p>Leave it empty to always wait for everybody.</p>
	</HelpPopover>
);

export const FreeAgencyDayHelp = () => (
	<HelpPopover className="ms-1" title="Free agency day every">
		<p>
			Free agency goes on a day at a time, or sooner if everybody is ready. The
			first day gets the whole time limit.
		</p>
		<p>Leave it empty to play its days by the schedule above.</p>
	</HelpPopover>
);

export const AwayHelp = () => (
	<HelpPopover className="ms-1" title="Away">
		<p>
			The league doesn't wait for you, and the game decides for your team, like
			it does for teams without a GM. It never trades for you.
		</p>
		<p>It's off again as soon as you do something in the league.</p>
	</HelpPopover>
);

export const RewindHelp = () => (
	<HelpPopover className="ms-1" maxWidth={MAX_WIDTH} title="Rewind">
		<p>
			This is for when something went wrong, like a day that was simmed too
			early. The league goes back to how it was, for everyone. Only the
			commissioner and co-commissioners can do it.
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
			rest. Everybody keeps the team and role they have now.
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
			<li>Enter your name and click "Join League".</li>
		</ol>
		<p>
			You don't need an account or a credit card. The league is then in your
			list of leagues, like any other.
		</p>
	</HelpPopover>
);

export const JoinTeamHelp = () => (
	<HelpPopover className="ms-1" title="Pick your team">
		<p>
			You run this team, and the other teams are run by your friends or the AI.
		</p>
		<p>
			Already in this league on another device? Then pick the team you already
			have, under "Taken".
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

export const DraftAlertsHelp = () => (
	<HelpPopover className="ms-1" title="Draft alerts">
		<p>
			Draft alerts go to your phone, if you turned on notifications, and to your
			team's post in the league's Discord.
		</p>
		<p>Every GM picks their own.</p>
	</HelpPopover>
);

export const DiscordIdHelp = () => (
	<HelpPopover
		className="ms-1"
		maxWidth={MAX_WIDTH}
		title="Your Discord user ID"
	>
		<p className="mb-1">
			This is a long number, not your username. In Discord:
		</p>
		<ol className="ps-3">
			<li className="mb-2">
				In your settings, go to Advanced and turn on Developer Mode.
			</li>
			<li className="mb-2">
				Open your own profile, or right click your name on a computer, and
				choose "Copy User ID".
			</li>
			<li>Paste it here.</li>
		</ol>
		<p>Everybody in the league's Discord can see your ID there already.</p>
	</HelpPopover>
);
