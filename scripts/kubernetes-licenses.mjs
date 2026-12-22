import fs from 'node:fs';
import path from 'node:path';
import {execFileSync} from 'node:child_process';

const root=path.resolve(import.meta.dirname,'..');
const engine=process.argv[2] || path.join(root,'engine');
// Fetch the complete pinned graph before inventorying it. go list omits Dir for
// uncached modules, which previously made notices depend on the builder's cache.
execFileSync('go',['mod','download','all'],{cwd:engine,stdio:'inherit'});
const modules=execFileSync('go',['list','-m','-f','{{.Path}}\t{{.Version}}\t{{.Dir}}','all'],{cwd:engine,encoding:'utf8'}).trim().split('\n');
const notices=['BoostSSH embedded Kubernetes engine — dependency notices','Generated from the pinned Go module graph.'];
const inventory=[];
// Microsoft Go vendors these Android crypto backend sources outside the app's
// module graph. Keep their pinned license texts in the shipped notices too.
for (const [name, version, filename] of [
  ['Microsoft Go crypto backend', '1.27.4-1', 'microsoft-cryptobackend.LICENSE.txt'],
  ['github.com/microsoft/go-crypto-openssl', 'v0.5.1-0.20261028132133-38f583a66fdf', 'microsoft-openssl.LICENSE.txt'],
]) {
  notices.push('\n'+name+' '+version+'\n'+'='.repeat(72), fs.readFileSync(path.join(engine,filename),'utf8'));
  inventory.push({module:name,version,licenses:[filename]});
}
for(const line of modules) {
  const [name,version,directory]=line.trim().split('\t');
  if(!version) continue;
  if(!directory) throw new Error('Missing pinned module source for license inventory: '+name);
  const files=fs.readdirSync(directory).filter(name=>/^(licen[cs]e|copying|notice)([._-].*)?$/i.test(name));
  inventory.push({module:name,version,licenses:files});
  notices.push('\n'+name+' '+version+'\n'+'='.repeat(72));
  if(!files.length) throw new Error('Missing license text for '+name+'@'+version);
  for(const file of files) if(fs.statSync(path.join(directory,file)).isFile()) notices.push(fs.readFileSync(path.join(directory,file),'utf8'));
}
const output=process.argv[3] || path.join(engine,'build/assets');fs.mkdirSync(output,{recursive:true});
fs.writeFileSync(path.join(output,process.argv[4] || 'kubernetes-notices.txt'),notices.join('\n'));
fs.mkdirSync(path.join(engine,'build'),{recursive:true});
fs.writeFileSync(path.join(engine,'build/modules.json'),JSON.stringify(inventory,null,2)+'\n');
console.log('Kubernetes dependency notices: '+inventory.length+' modules');
