# C:\Projetos\agente_pipeline\scripts\generate_dlt.py
#
# Gera os arquivos de pipeline DLT a partir dos templates em dlt_templates,
# substituindo o placeholder NOME_DA_TABELA pelo nome informado.

import sys
import os
from typing import Dict


# Diretório base do projeto (pai do diretório scripts)
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATES_DIR_DEFAULT = os.path.join(BASE_DIR, "dlt_templates")


def validate_inputs(table_name: str, templates_dir: str) -> None:
    if not table_name:
        raise ValueError("Nome da tabela não fornecido. Use: python generate_dlt.py <table_name>")

    if not os.path.exists(templates_dir):
        raise FileNotFoundError(f"Diretório de templates não encontrado: {templates_dir}")


def load_template(path: str) -> str:
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


def save_file(path: str, content: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)


def generate_pipeline(table_name: str, templates_dir: str, output_dir: str) -> Dict[str, str]:
    validate_inputs(table_name, templates_dir)
    os.makedirs(output_dir, exist_ok=True)

    # Map de arquivos de template -> arquivos de saída
    files_map = {
        "setup_template.py": "setup.py",
        "schema_template.py": "schemas.py",
        "pipeline_template.yaml": f"pipeline_{table_name}.yaml",
        "README.md": "README.md",
    }

    generated_files: Dict[str, str] = {}

    for template_name, output_name in files_map.items():
        template_path = os.path.join(templates_dir, template_name)
        if not os.path.exists(template_path):
            raise FileNotFoundError(f"Template não encontrado: {template_path}")

        content = load_template(template_path)
        # Substitui o placeholder pelo nome real da tabela
        content = content.replace("NOME_DA_TABELA", table_name)

        output_path = os.path.join(output_dir, output_name)
        save_file(output_path, content)
        generated_files[output_name] = output_path
        print(f"Gerado: {output_path}")

    return generated_files


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Uso: python generate_dlt.py <nome_da_tabela> [templates_dir] [output_dir]")
        sys.exit(1)

    table_name = sys.argv[1]
    templates_dir = sys.argv[2] if len(sys.argv) > 2 else TEMPLATES_DIR_DEFAULT
    output_dir = sys.argv[3] if len(sys.argv) > 3 else os.path.join("output", table_name)

    try:
        generated = generate_pipeline(table_name, templates_dir, output_dir)
        print("\nArquivos gerados para a tabela", table_name)
        for name, path in generated.items():
            print(f"- {name}: {path}")
    except Exception as e:
        print(f"Erro ao gerar pipeline: {e}")
        sys.exit(1)
