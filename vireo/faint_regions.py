"""The iNat21 decision shared by Process and portable subject validation."""

INAT21_ID = "timm-inat21-eva02-l"
# The model's description groups can fill in a missing taxonomy class.
LABEL_CLASSES = {
    "Bird": "Aves", "Mammal": "Mammalia", "Reptile": "Reptilia", "Amphibian": "Amphibia",
}


def recognizes_faint_animal(animal_class: object, score: float) -> bool:
    """Use the top softmax probability over all iNat21 labels, never the raw logit."""
    return animal_class in LABEL_CLASSES.values() and 0.5 <= score <= 1
