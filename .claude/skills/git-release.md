# Git Release 確認

リリースタグの状態を確認する際の手順。

## リモートタグ確認手順

**重要**: リモートタグを確認する前に必ず`git fetch --tags`を実行すること。

1. まずリモートから最新情報を取得:
   ```bash
   git fetch --tags
   ```

2. ローカルとリモートのタグを比較:
   ```bash
   # ローカルタグ
   git tag -l --sort=-v:refname | head -10

   # リモートタグ
   git ls-remote --tags origin | tail -10
   ```

3. 特定のタグがリモートに存在するか確認:
   ```bash
   git ls-remote --tags origin | grep "v0.5.12"
   ```

## pre-pushフックの動作

- VERSIONファイルが変更された場合のみタグ作成
- タグ作成後、自動でリモートにプッシュ
- Dockerイメージのビルド＆GHCRへのプッシュは、タグのpushを受けてGitHub Actions（docker-publish.yml）が実行

## トラブルシューティング

### タグがプッシュされない場合
1. VERSIONファイルが変更されているか確認
2. pre-pushフックが実行可能か確認: `ls -la .git/hooks/pre-push`

### イメージが公開されない場合
1. 実行結果を確認: `gh run list --workflow docker-publish.yml`
2. 手動で再実行: `gh workflow run docker-publish.yml`（mainのVERSIONを使う）
