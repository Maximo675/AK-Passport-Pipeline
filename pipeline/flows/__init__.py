# Imports lazy para evitar RuntimeWarning ao rodar os flows como __main__.
# Use: from pipeline.flows.full_pipeline import ak_passport_pipeline

def __getattr__(name: str):
    if name == "ak_passport_pipeline":
        from pipeline.flows.full_pipeline import ak_passport_pipeline
        return ak_passport_pipeline
    if name == "validar_banco":
        from pipeline.flows.validate_db import validar_banco
        return validar_banco
    if name == "novos_paises":
        from pipeline.flows.new_countries import novos_paises
        return novos_paises
    raise AttributeError(f"module 'pipeline.flows' has no attribute {name!r}")

__all__ = ["ak_passport_pipeline", "validar_banco", "novos_paises"]
