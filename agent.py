import os
import sys
import time
import json
import asyncio
import subprocess
import requests
import websockets
from dotenv import load_dotenv
from google import genai
from google.genai import types

load_dotenv()

async def ws_listener(ws_url, secret, state_container):
    headers = {"Authorization": f"Bearer {secret}"}
    try:
        async with websockets.connect(ws_url, additional_headers=headers) as websocket:
            print("[SKYNET RUNNER] Conectado ao WebSocket de controle em tempo real.")
            async for message in websocket:
                try:
                    data = json.loads(message)
                    acao = data.get("acao")
                    if acao == "cancelar":
                        print("[SKYNET RUNNER] Comando de cancelamento recebido via WebSocket.")
                        state_container["cancelled"] = True
                    elif acao == "instrucao_extra":
                        extra = data.get("instrucao", "")
                        if extra:
                            print(f"[SKYNET RUNNER] Instrução extra recebida: {extra}")
                            state_container["instrucoes"] += f"\n{extra}"
                except Exception as e:
                    print(f"[SKYNET RUNNER] Erro ao processar mensagem WS: {e}")
    except Exception as e:
        print(f"[SKYNET RUNNER] Aviso: Conexão WebSocket encerrada ou indisponível: {e}")

async def gerar_com_fallback(client, contents, config):
    modelos = ['gemma-4-26b-a4b-it', 'gemma-4-31b-it', 'gemini-3.5-flash-lite']
    for idx, modelo in enumerate(modelos):
        try:
            print(f"[SKYNET RUNNER] Tentando gerar conteúdo com o modelo: {modelo}")
            response = client.models.generate_content(
                model=modelo,
                contents=contents,
                config=config
            )
            return response
        except Exception as e:
            err_str = str(e)
            print(f"[SKYNET RUNNER] Falha com modelo {modelo}: {e}")
            if "503" in err_str or "429" in err_str or "UNAVAILABLE" in err_str or "RESOURCE_EXHAUSTED" in err_str:
                print(f"[SKYNET RUNNER] Erro de disponibilidade/cota detectado. Aguardando 5 segundos...")
                await asyncio.sleep(5)
            if idx == len(modelos) - 1:
                raise e
    raise Exception("Todos os modelos da lista de fallback falharam.")

async def async_main():
    task_id = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("TASK_ID")
    worker_url = os.environ.get("WORKER_URL", "https://skynet-nexus-throw.eneagonlosamigos.workers.dev")
    callback_secret = os.environ.get("CALLBACK_SECRET", "secret-token")
    api_key = os.environ.get("GEMINI_API_KEY")

    if not task_id or not api_key:
        print("Erro: TASK_ID ou GEMINI_API_KEY não encontrados no ambiente.")
        sys.exit(1)

    print(f"[SKYNET RUNNER] Buscando detalhes da tarefa {task_id} em {worker_url}...")
    headers = {"Authorization": f"Bearer {callback_secret}"}
    
    try:
        res = requests.get(f"{worker_url}/api/task/{task_id}", headers=headers, timeout=15)
        if res.status_code != 200:
            print(f"Erro ao buscar tarefa: HTTP {res.status_code} - {res.text}")
            sys.exit(1)
        task_data = res.json()
    except Exception as e:
        print(f"Erro de conexão ao buscar tarefa: {e}")
        sys.exit(1)

    task_response = task_data.get("task", task_data)
    projeto_nome = task_response.get("projeto", "projeto-novo")
    instrucoes = task_response.get("instrucoes", "Criar aplicação básica.")
    comando_teste = task_response.get("comando_teste", "")
    callback_url = task_data.get("callback_url", f"{worker_url}/callback")

    workspace_dir = os.path.join(".", "workspace", projeto_nome)
    os.makedirs(workspace_dir, exist_ok=True)

    state_container = {"cancelled": False, "instrucoes": instrucoes}

    # Iniciar WebSocket em background
    ws_base = worker_url.replace("https://", "wss://").replace("http://", "ws://")
    ws_url = f"{ws_base}/ws/agente?task_id={task_id}"
    ws_task = asyncio.create_task(ws_listener(ws_url, callback_secret, state_container))

    client = genai.Client(api_key=api_key, http_options={"api_version": "v1beta"})

    print(f"[SKYNET RUNNER] Iniciando execução para o projeto: {projeto_nome}")

    # Etapa 1: Obter plano JSON (máximo 5 arquivos)
    plan_prompt = f"""
Você é um agente de engenharia de software especialista (multi-linguagem).
Com base nas instruções abaixo, liste em formato estrito JSON um array de objetos contendo os caminhos relativos dos arquivos (máximo 5 arquivos) que devem ser criados para este projeto.
Responda APENAS com o JSON válido, sem markdown extra, no seguinte formato:
[
  {{"path": "arquivo1.ext", "description": "Descrição breve"}},
  {{"path": "arquivo2.ext", "description": "Descrição breve"}}
]

Instruções:
{state_container["instrucoes"]}
"""

    try:
        response_plan = await gerar_com_fallback(
            client,
            plan_prompt,
            types.GenerateContentConfig(
                thinking_config=types.ThinkingConfig(thinking_level='MINIMAL'),
                temperature=0.2
            )
        )
        plan_text = response_plan.text.strip()
        if plan_text.startswith("```"):
            plan_text = plan_text.split("```")[1]
            if plan_text.startswith("json"):
                plan_text = plan_text[4:]
            plan_text = plan_text.strip()
            if plan_text.endswith("```"):
                plan_text = plan_text[:-3].strip()

        files_to_create = json.loads(plan_text)
        if not isinstance(files_to_create, list):
            raise ValueError("O plano não é um array JSON.")
        files_to_create = files_to_create[:5]
    except Exception as e:
        print(f"Erro ao obter plano de arquivos: {e}")
        send_callback(callback_url, callback_secret, task_id, "failed", f"Erro ao gerar plano: {str(e)[:200]}")
        sys.exit(1)

    print(f"[SKYNET RUNNER] Plano aprovado com {len(files_to_create)} arquivos.")
    await asyncio.sleep(5)

    created_files = []
    for idx, item in enumerate(files_to_create):
        if state_container["cancelled"]:
            print("[SKYNET RUNNER] Tarefa cancelada por instrução remota.")
            send_callback(callback_url, callback_secret, task_id, "cancelled", "Tarefa cancelada via WebSocket.")
            sys.exit(0)

        file_path = item.get("path")
        file_desc = item.get("description", "")
        if not file_path:
            continue

        file_prompt = f"""
Crie o conteúdo completo e funcional para o arquivo '{file_path}' ({file_desc}) do projeto '{projeto_nome}'.
Contexto geral / instruções do projeto:
{state_container["instrucoes"]}

Regras:
- Retorne APENAS o código/conteúdo do arquivo puro, sem explicações textuais fora do código.
- Suporte qualquer linguagem necessária (Python, TypeScript, HTML/CSS, Go, Rust, etc.).
"""

        print(f"[SKYNET RUNNER] Gerando arquivo {idx+1}/{len(files_to_create)}: {file_path}")
        try:
            response_file = await gerar_com_fallback(
                client,
                file_prompt,
                types.GenerateContentConfig(
                    thinking_config=types.ThinkingConfig(thinking_level='MINIMAL'),
                    temperature=0.2
                )
            )
            code_content = response_file.text.strip()
            if code_content.startswith("```"):
                lines = code_content.splitlines()
                if lines[0].startswith("```"):
                    lines = lines[1:]
                if lines and lines[-1].strip() == "```":
                    lines = lines[:-1]
                code_content = "\n".join(lines)

            full_path = os.path.join(workspace_dir, file_path)
            os.makedirs(os.path.dirname(full_path), exist_ok=True)
            with open(full_path, "w", encoding="utf-8") as f:
                f.write(code_content)
            
            created_files.append(file_path)
            print(f"[SKYNET RUNNER] Arquivo salvo: {full_path}")

            # Pausa para respeitar limite de 16k TPM
            if idx > 0 and idx % 2 == 0:
                print("[SKYNET RUNNER] Pausando por 15 segundos para respeitar limite de TPM (16k)...")
                await asyncio.sleep(15)
            else:
                await asyncio.sleep(2)

        except Exception as e:
            print(f"Erro ao gerar arquivo {file_path}: {e}")

    # Executar testes se fornecidos
    test_output = ""
    if comando_teste:
        print(f"[SKYNET RUNNER] Executando comando de teste: {comando_teste}")
        try:
            result = subprocess.run(
                comando_teste,
                shell=True,
                cwd=workspace_dir,
                capture_output=True,
                text=True,
                timeout=60
            )
            test_output = f" | Test exit code: {result.returncode}"
            print(f"[SKYNET RUNNER] Testes executados. Código de saída: {result.returncode}")
        except Exception as e:
            print(f"[SKYNET RUNNER] Erro ao executar testes: {e}")

    summary_msg = f"Projeto {projeto_nome} criado com sucesso. Arquivos: {', '.join(created_files)}{test_output}"
    if len(summary_msg) > 300:
        summary_msg = summary_msg[:297] + "..."

    send_callback(callback_url, callback_secret, task_id, "success", summary_msg)
    print("[SKYNET RUNNER] Tarefa concluída com sucesso.")

    try:
        ws_task.cancel()
    except:
        pass

def send_callback(url, secret, task_id, status, summary):
    if not url:
        return
    headers = {
        "Authorization": f"Bearer {secret}",
        "Content-Type": "application/json"
    }
    payload = {
        "task_id": task_id,
        "status": status,
        "summary": summary
    }
    try:
        res = requests.post(url, json=payload, headers=headers, timeout=10)
        print(f"[SKYNET RUNNER] Callback enviado. Status code: {res.status_code}")
    except Exception as e:
        print(f"[SKYNET RUNNER] Erro ao enviar callback: {e}")

def main():
    asyncio.run(async_main())

if __name__ == "__main__":
    main()
