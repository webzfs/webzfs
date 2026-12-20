---
name: Bug report
about: Create a report to help me figure out what the problem is
title: ''
labels: ''
assignees: q5sys

---

**What OS/Distro are you using?**

**What version of WebZFS are you running?**
It'll be at the top of the page.

**Describe the bug**
A clear and concise description of what the bug is.

**To Reproduce**
Steps to reproduce the behavior:
1. Go to '...'
2. Click on '....'
3. Scroll down to '....'
4. See error

**Screenshots**
If applicable, add screenshots to help explain your problem.

**Logs**

If you are on linux please attach: 
- service webzfs status
- journalctl -u webzfs | tail -200

If you are on one of the BSDs please attach: 
- service webzfs status (FreeBSD) or /etc/rc.d/webzfs status (NetBSD)
- grep -i zfs /var/log/messages | tail -200
- cat /opt/webzfs/gunicorn.log | tail -200

**Additional context**
Add any other context about the problem here.
