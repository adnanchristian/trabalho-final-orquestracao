# Como gravar o pitch

Não grave ainda se alguma janela abaixo não estiver aberta. O vídeo não foi gravado e nada foi enviado ao AVA.

## Já deixado pronto nesta máquina

- Docker Compose no ar: webserver, scheduler e Postgres saudáveis
- Airflow: [http://localhost:8088](http://localhost:8088)
- Login: usuário `airflow`, senha `airflow`
- DAG `medallion_ecommerce_pipeline` aberto na Grid, já logado
- Slides: `C:\Users\adnan\Documents\trabalho-final-orquestracao\pitch\apresentacao-medallion.pptx`
- README: `C:\Users\adnan\Documents\trabalho-final-orquestracao\README.md`
- Terminal na pasta `C:\Users\adnan\Documents\trabalho-final-orquestracao`
- Clipchamp aberto
- Roteiro: `C:\Users\adnan\Documents\trabalho-final-orquestracao\pitch\roteiro-clipchamp.txt`

Se a UI pedir login de novo: `airflow` / `airflow`.

## Ordem na tela

1. Slide 1, depois 2, 3, 4 e 5, falando as partes 1 e 2.
2. Slide 6, depois terminal com `docker compose ps`.
3. Navegador na Grid do DAG, depois Graph.
4. Trigger DAG e esperar ficar verde, uns 30 segundos.
5. Log de `bronze.ingest_products_bronze` e o `source_mode`.
6. Terminal com o `SELECT` da `gold.daily_kpis`.
7. Trigger de novo, esperar verde, repetir a contagem da gold.
8. Slides 7 e 8.

Comandos da demo, para colar no terminal e não ler no teleprompter:

```powershell
docker compose ps
docker compose exec postgres psql -U airflow -d medallion_analytics -c "SELECT execution_date, total_products, total_carts, estimated_revenue, source_mode, loaded_at FROM gold.daily_kpis ORDER BY execution_date;"
docker compose exec postgres psql -U airflow -d medallion_analytics -c "SELECT execution_date, COUNT(*) FROM gold.daily_kpis GROUP BY execution_date ORDER BY execution_date;"
```

Anote a contagem da primeira consulta. Depois do segundo trigger, a contagem por data tem que continuar igual.

## Clipchamp

1. No Clipchamp, clique em **Criar um vídeo**.
2. Abra **Gravar e criar**.
3. Escolha **Tela e câmera**.
4. Ligue o script / teleprompter. No app em português pode aparecer como **Script**. Fica nos três pontinhos ou no botão de script.
5. Cole só a **Parte 1**. Não cole o arquivo inteiro.
6. Ajuste a velocidade. O Clipchamp recomenda 120 a 150 palavras por minuto. Comece perto de 130.
7. Dê play no script para a rolagem automática.
8. Compartilhe a **tela inteira**, senão some o PowerPoint ou o terminal na troca de janela.
9. Se o script aparecer na captura, use **Pop out** e arraste a janela do script para fora da área gravada, ou deixe o teleprompter visível só para você e aceite que ele entra no quadro.
10. Grave. No fim da parte, pare, salve, cole a próxima parte e grave o trecho seguinte.
11. Junte os clipes na linha do tempo, corte silêncio longo e exporte.

Linha entre colchetes é dica de tela. Não leia em voz alta.

Limite usado no roteiro: **1200 caracteres por parte**. Se o Clipchamp cortar o texto colado, avise e a parte precisa ser dividida de novo.

## Depois de gravar

O enunciado pede o link do vídeo e a instrução de acesso na documentação. Isso entra no README depois da gravação. Não envie ao AVA agora.
