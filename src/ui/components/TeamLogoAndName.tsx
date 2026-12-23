import { LogoLink } from "./LogoLink.tsx";

type Team = {
	seasonAttrs: {
		imgURL?: string;
		imgURLSmall?: string;
		abbrev: string;
		name: string;
		region: string;
	};
	tid: number;
};

const TeamLogoAndName = ({
	t,
	url,
	noAbbrev,
	noLogo,
}: {
	t: Team;
	url: string;
	noAbbrev?: boolean;
	noLogo?: boolean;
}) => {
	return (
		<div className="d-flex align-items-center">
			<LogoLink
				href={url}
				imgURL={noLogo ? undefined : t.seasonAttrs.imgURL}
				imgURLSmall={noLogo ? undefined : t.seasonAttrs.imgURLSmall}
			>
				<span className={noAbbrev ? "" : "d-none d-sm-inline"}>
					{t.seasonAttrs.region} {t.seasonAttrs.name}
				</span>
				<span className={noAbbrev ? "d-none" : "d-sm-none"}>
					{t.seasonAttrs.abbrev}
				</span>
			</LogoLink>
		</div>
	);
};

export const wrappedTeamLogoAndName = (
	t: Team,
	url: string,
	options?: {
		noAbbrev?: boolean;
		noLogo?: boolean;
	},
) => ({
	value: <TeamLogoAndName t={t} url={url} {...options} />,
	searchValue: `${t.seasonAttrs.region} ${t.seasonAttrs.name} ${t.seasonAttrs.abbrev}`,
	sortValue: `${t.seasonAttrs.region} ${t.seasonAttrs.name} ${t.seasonAttrs.abbrev}`,
});

export default TeamLogoAndName;
