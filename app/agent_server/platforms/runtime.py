"""L6 composition: connect platform-independent services and transport factories."""
from services.owner_dialogue import OwnerDialogue
from services.owner_dialogue.memory import OwnerMemoryClient
from nekopower.host.platform_adapters import build_platform_registry
from nekopower.host.platform_router import PlatformRouter
from .catalog import builtin_platform_definitions
from services.platform_media import PlatformMedia
from utils.platform_vision import describe_platform_image
from app.agent_server.platform_recording import transcribe_platform_recording


def build_platform_runtime(host, *, character, enabled):
    definitions = builtin_platform_definitions()
    media = PlatformMedia(transcribe=transcribe_platform_recording, describe=describe_platform_image)
    router = PlatformRouter(host.ledger, host.channel_adapter, OwnerDialogue(OwnerMemoryClient()),
                            character, media=media, sources=tuple(d.descriptor.source for d in definitions), enabled=enabled)
    registry = build_platform_registry(host.paths.root, router, definitions=definitions, enabled=enabled)
    return registry, router
