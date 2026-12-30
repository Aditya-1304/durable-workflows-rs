Output docs/demo.gif
Output docs/demo.mp4

Require demo
Require durablegres

Set Shell bash
Set FontFamily "JetBrains Mono"
Set FontSize 24
Set Width 1280
Set Height 900
Set Padding 28
Set Margin 24
Set MarginFill "#89b4fa"
Set BorderRadius 12
Set WindowBar Colorful
Set Theme "Catppuccin Mocha"
Set TypingSpeed 28ms
Set Framerate 30

Hide
Type "clear"
Enter
Show

Type "# Queue an order, then kill -9 the worker halfway"
Enter
Type "ID=$(demo order)"
Enter
Sleep 800ms
Type "demo work & sleep 3; kill -9 $!; wait"
Sleep 500ms
Enter
Wait+Screen@15s /Killed/
Sleep 1800ms

Type "clear"
Enter
Type "# The worker is dead, but its finished steps are in Postgres"
Enter
Type "durablegres show $ID"
Enter
Sleep 4s

Type "clear"
Enter
Type "# Start a new worker: finished steps do not run again"
Enter
Type "demo work"
Enter
Wait+Screen@30s /all orders finished/
Sleep 1800ms

Type "clear"
Enter
Type "# Every step is done, and the card was charged once"
Enter
Type "durablegres show $ID"
Enter
Sleep 5s
