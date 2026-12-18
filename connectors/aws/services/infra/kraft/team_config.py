"""Connector team identities, topic pairs, and tunnel addresses for the Mumbai pilot."""

TEAMS = {
    "snowflake": (
        "atlas.execution.requested.snowflake.v1",
        "atlas.execution.observed.snowflake.v1",
    ),
    "mainframe": (
        "atlas.execution.requested.mainframe.v1",
        "atlas.execution.observed.mainframe.v1",
    ),
    "http": ("atlas.execution.requested.http.v1", "atlas.execution.observed.http.v1"),
    "openshift": (
        "atlas.execution.command.openshift.team.v1",
        "atlas.execution.observed.openshift.team.v1",
    ),
}
PEER_ADDRESSES = {
    "snowflake": "10.203.47.2/32",
    "mainframe": "10.203.47.3/32",
    "http": "10.203.47.4/32",
    "openshift": "10.203.47.5/32",
}
TEAM_PARAMETERS = "/atlas/pilot/kafka/teams/"


def username(team):
    if team not in TEAMS:
        raise ValueError("Unknown Atlas connector team")
    return "atlas-team-" + team
