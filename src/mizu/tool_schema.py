"""Shared constructors for the bounded tool schema subset."""


def obj(properties: dict | None = None, required: tuple[str, ...] = ()) -> dict:
    return {"type": "object", "properties": properties or {}, "required": list(required),
            "additionalProperties": False}


def text(maximum: int = 32768) -> dict:
    return {"type": "string", "maxLength": maximum}


def array(items: dict, maximum: int = 30) -> dict:
    return {"type": "array", "items": items, "maxItems": maximum}
