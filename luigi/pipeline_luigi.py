"""
pipeline_luigi.py — Equivalente del pipeline de ventas en Luigi.

Demuestra cómo el mismo flujo (extraer -> validar -> transformar -> cargar)
se modela en Luigi con Tasks que declaran sus output() y requires().

Ejecutar:
    pip install luigi pandas
    python pipeline_luigi.py

Para forzar reproceso, borra la carpeta /tmp/luigi/ antes de correr:
    rm -rf /tmp/luigi
"""
from __future__ import annotations

import os
from datetime import date

import luigi
import pandas as pd


BASE_DIR = "/tmp/luigi"


# =============================================================================
class ExtraerVentas(luigi.Task):
    """Genera el archivo crudo de ventas para una fecha dada."""

    fecha = luigi.DateParameter(default=date.today())

    def output(self):
        return luigi.LocalTarget(f"{BASE_DIR}/ventas_raw_{self.fecha}.csv")

    def run(self):
        os.makedirs(BASE_DIR, exist_ok=True)
        df = pd.DataFrame(
            {
                "producto": ["A", "B", "C", "D"],
                "monto":    [12000, 8500, 23000, 5000],
            }
        )
        df.to_csv(self.output().path, index=False)
        print(f"[ExtraerVentas] {len(df)} filas escritas")


# =============================================================================
class ValidarVentas(luigi.Task):
    """Valida que los montos sean positivos. Si pasa, deja un flag."""

    fecha = luigi.DateParameter(default=date.today())

    def requires(self):
        return ExtraerVentas(fecha=self.fecha)

    def output(self):
        return luigi.LocalTarget(f"{BASE_DIR}/validado_{self.fecha}.flag")

    def run(self):
        df = pd.read_csv(self.input().path)
        assert df["monto"].min() > 0, "Hay montos no positivos"
        with open(self.output().path, "w") as f:
            f.write("OK")
        print(f"[ValidarVentas] {len(df)} filas validadas")


# =============================================================================
class TransformarVentas(luigi.Task):
    """Calcula monto neto. Usa el archivo crudo (no el flag de validación)."""

    fecha = luigi.DateParameter(default=date.today())

    def requires(self):
        # Depende de la validación, pero LEE del crudo de extraer
        return ValidarVentas(fecha=self.fecha)

    def output(self):
        return luigi.LocalTarget(f"{BASE_DIR}/ventas_clean_{self.fecha}.csv")

    def run(self):
        df = pd.read_csv(f"{BASE_DIR}/ventas_raw_{self.fecha}.csv")
        df["monto_neto"] = (df["monto"] / 1.19).round(0)
        df.to_csv(self.output().path, index=False)
        print(f"[TransformarVentas] {len(df)} filas transformadas")


# =============================================================================
class CargarVentas(luigi.Task):
    """Marca como cargadas. En la vida real haría df.to_sql(...) aquí."""

    fecha = luigi.DateParameter(default=date.today())

    def requires(self):
        return TransformarVentas(fecha=self.fecha)

    def output(self):
        return luigi.LocalTarget(f"{BASE_DIR}/loaded_{self.fecha}.flag")

    def run(self):
        df = pd.read_csv(self.input().path)
        with open(self.output().path, "w") as f:
            f.write(f"OK {len(df)} filas {self.fecha}")
        print(f"[CargarVentas] {len(df)} filas marcadas como cargadas")


# =============================================================================
if __name__ == "__main__":
    # local_scheduler=True evita levantar el luigid central; útil en clase.
    luigi.build(
        [CargarVentas()],
        local_scheduler=True,
        log_level="INFO",
    )
