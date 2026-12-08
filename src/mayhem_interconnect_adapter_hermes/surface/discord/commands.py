"""Discord's picker and the operator's guild command payload share this definition."""

import json
import logging

import discord
from discord import app_commands


class MayhemCommands(app_commands.Group, name="mayhem", description="Mayhem peer conversations", guild_only=True):
    def __init__(self, invoke):
        super().__init__()
        self.invoke = invoke

    async def on_error(self, interaction, error):
        # A stale picker can fail SDK option validation before invoke gets its ACK.
        if isinstance(error, (app_commands.CommandSignatureMismatch, app_commands.TransformerError)):
            if not interaction.response.is_done():
                await interaction.response.send_message("Mayhem options have changed. Reopen the command picker.",
                                                        ephemeral=True)
        else:
            logging.getLogger(__name__).warning("Mayhem Discord interaction response unavailable (%s).",
                                                type(error).__name__)

    @app_commands.command(name="list", description="Show numbered peers and their session keys")
    @app_commands.describe(next_page="Show the next page", machine_name="Exact machine name", cwd="Exact working directory")
    async def peers(self, interaction: discord.Interaction, next_page: bool = False,
                    machine_name: str | None = None, cwd: str | None = None):
        await self.invoke(interaction, "list", next_page=next_page, machine_name=machine_name, cwd=cwd)

    @app_commands.command(name="list-cwd", description="Show numbered peers in a working directory")
    @app_commands.describe(next_page="Show the next page", cwd="Exact working directory")
    async def cwd_peers(self, interaction: discord.Interaction, next_page: bool = False, cwd: str | None = None):
        await self.invoke(interaction, "list-cwd", next_page=next_page, cwd=cwd)

    @app_commands.command(name="list-machine", description="Show numbered peers grouped by their registered machine")
    @app_commands.describe(next_page="Show the next page", machine_name="Exact machine name")
    async def machine(self, interaction: discord.Interaction, next_page: bool = False,
                      machine_name: str | None = None):
        await self.invoke(interaction, "list-machine", next_page=next_page, machine_name=machine_name)

    @app_commands.command(description="Send one message immediately to a peer")
    @app_commands.describe(to="Number in your last list, or an exact Mayhem session key", text="Message to send")
    async def send(self, interaction: discord.Interaction, to: str, text: str):
        await self.invoke(interaction, "send", to=to, text=text)

    @app_commands.command(description="Show incoming and outgoing Mayhem question status")
    async def history(self, interaction: discord.Interaction):
        await self.invoke(interaction, "history")

    @app_commands.command(description="Resume the same Mayhem session and stop notifications")
    async def reconnect(self, interaction: discord.Interaction):
        await self.invoke(interaction, "reconnect")

    @app_commands.command(description="Receive Mayhem notifications in this thread")
    async def listen(self, interaction: discord.Interaction):
        await self.invoke(interaction, "listen")

    @app_commands.command(description="Stop receiving notifications")
    async def unlisten(self, interaction: discord.Interaction):
        await self.invoke(interaction, "unlisten")


def command_schema():
    """One guild create/edit payload, excluding the SDK's global-only fields."""
    tree = app_commands.CommandTree(discord.Client(intents=discord.Intents.none()))
    schema = MayhemCommands(None).to_dict(tree)
    return {key: value for key, value in schema.items() if key not in {"contexts", "integration_types", "dm_permission"}}


if __name__ == "__main__":
    print(json.dumps(command_schema(), ensure_ascii=False, sort_keys=True))
