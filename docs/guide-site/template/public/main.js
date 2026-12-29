// The version menu and the notice on every page of the user guide (#277).
//
// tools/guide-site.py builds one copy of the guide per release, each in its own folder, and writes versions.json
// beside them. This script is at <version>/public/main.js, so both are found from its own address.

const versionFolder = new URL('../', import.meta.url)
const guideRoot = new URL('../../', import.meta.url)

export default {
  iconLinks: [
    { icon: 'github', href: 'https://github.com/sujanto-gaws/KopiQueue', title: 'GitHub' }
  ],
  start
}

async function start() {
  let data
  try {
    const response = await fetch(new URL('versions.json', guideRoot))
    if (!response.ok) return
    data = await response.json()
  } catch {
    return // The pages still say their version in the title; only the menu is missing.
  }

  const path = versionFolder.pathname.split('/').filter(Boolean).pop()
  const current = data.versions.find(v => v.path === path)
  const latest = data.versions.find(v => v.path === data.latest)
  if (!current || !latest) return

  // The same page in another version, or that version's first page if it doesn't have this one.
  const page = location.pathname.startsWith(versionFolder.pathname)
    ? location.pathname.slice(versionFolder.pathname.length) || 'index.html'
    : 'index.html'
  const address = version => {
    const has = version.pages.includes(page)
    return new URL(`${version.path}/${has ? page : 'index.html'}`, guideRoot).href + (has ? location.hash : '')
  }

  const picker = document.createElement('select')
  picker.id = 'version-picker'
  picker.className = 'form-select form-select-sm'
  picker.setAttribute('aria-label', 'Version of KopiQueue that these pages describe')
  for (const version of data.versions) {
    const option = document.createElement('option')
    option.value = version.path
    option.selected = version === current
    option.textContent = version.unreleased
      ? 'Unreleased (main)'
      : `${version.name}${version === latest ? ' (latest)' : ''}`
    if (version.release) option.title = `KopiQueue ${version.release}`
    picker.append(option)
  }
  picker.addEventListener('change', () => {
    location.href = address(data.versions.find(v => v.path === picker.value))
  })
  document.querySelector('.navbar-brand')?.after(picker)

  if (current === latest) return
  const notice = document.createElement('div')
  notice.id = 'version-notice'
  notice.className = 'alert alert-warning'
  notice.setAttribute('role', 'note')
  const link = document.createElement('a')
  link.href = address(latest)
  link.textContent = latest.unreleased ? 'the unreleased pages' : `the pages for ${latest.name}`
  notice.append(
    current.unreleased
      ? 'These pages come from the main branch. They can describe changes that aren\'t released yet. '
      : `These pages describe KopiQueue ${current.name}, which isn't the latest release. `,
    latest.unreleased ? 'No release has a guide yet: see ' : 'The latest release is described by ',
    link,
    '.')
  document.querySelector('article')?.prepend(notice)
}
